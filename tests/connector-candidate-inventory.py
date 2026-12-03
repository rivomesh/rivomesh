#!/usr/bin/env python3
"""Join a read-only connector workbook with the repository catalog and captured role evidence."""

import argparse
from collections import Counter, defaultdict
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess

from openpyxl import load_workbook

ROOT = Path(__file__).resolve().parents[1]
CONSOLE = ROOT / "runtime/src/main/resources/console"


def catalog_candidates():
    script = """
        const {readFileSync}=require('node:fs'), vm=require('node:vm'), window={};
        for(const file of process.argv.slice(1)) vm.runInNewContext(readFileSync(file,'utf8'),{window});
        process.stdout.write(JSON.stringify({assessments:window.RivomeshAdapterAssessments,roadmap:window.RivomeshAdapterRoadmap}));
    """
    return json.loads(subprocess.check_output(
        ["node","-e",script,str(CONSOLE/"adapter-assessments.js"),str(CONSOLE/"adapter-roadmap.js")],text=True))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workbook",type=Path)
    parser.add_argument("capability_response",type=Path,help="Captured JSON response from /api/capabilities")
    parser.add_argument("output",type=Path)
    args=parser.parse_args()
    workbook=load_workbook(args.workbook,read_only=True,data_only=True)
    try:
        sheet=workbook["扩展连接器"]
        headers,*content=sheet.iter_rows(values_only=True)
    finally:
        workbook.close()
    rows=[dict(zip(headers,values)) for values in content if values[0] is not None]
    candidates=catalog_candidates()
    assessments=candidates["assessments"]
    # The assessment file declares the same workbook span and preserves its row order.
    assert len(rows)==len(assessments) and [row["序号"] for row in rows]==list(range(1,len(rows)+1))
    assert len({item["id"] for item in assessments})==len(rows)
    planned={item["id"]:item for item in candidates["roadmap"]}
    actual=defaultdict(list)
    for row in json.loads(args.capability_response.read_text()):
        actual[row["id"]].append({key:value for key,value in row.items()
                                 if key in ("role","status","verificationScope","connectionSetup","taskJournal",
                                            "journalConnection","sqlWorkspace","note","noteZh")})
    inventory=[]
    for row,candidate in zip(rows,assessments):
        identity=candidate["id"]
        display=row["产品 / 协议 / 格式"]
        normalize=lambda value: re.sub(r"[\W_]+","",value.casefold())
        inventory.append({
            "id":identity,"workbook":row,"catalogName":candidate["name"],
            "nameDiffers":normalize(display)!=normalize(candidate["name"]),
            "roadmap":planned.get(identity),"roleEvidence":actual.get(identity,[]),
            "status":"CAPABILITY_RECORDED" if identity in actual else "PLANNED" if identity in planned else "ASSESSMENT",
        })
    identifiers={item["id"] for item in inventory}
    extras={identity:{"roleEvidence":actual.get(identity,[]),"roadmap":planned.get(identity)}
            for identity in sorted(set(actual)|set(planned)) if identity not in identifiers}
    result={
        "workbookSha256":sha256(args.workbook.read_bytes()).hexdigest(),
        "capabilityResponseSha256":sha256(args.capability_response.read_bytes()).hexdigest(),
        "worksheet":"扩展连接器","count":len(rows),
        "categories":dict(Counter(row["一级分类"] for row in rows)),
        "coverage":dict(Counter(item["status"] for item in inventory)),
        "inventory":inventory,"additionalCatalogEntries":extras,
    }
    args.output.write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
    print(f"CANDIDATE_INVENTORY {len(rows)} workbook rows, {len(extras)} additional catalog entries, {result['coverage']}")


if __name__=="__main__":
    main()
