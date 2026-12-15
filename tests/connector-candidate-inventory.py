#!/usr/bin/env python3
"""Join a read-only connector workbook with the repository catalog and captured role evidence."""

import argparse
from collections import Counter, defaultdict
from hashlib import sha256
import json
from pathlib import Path
import re

from openpyxl import load_workbook

ROOT = Path(__file__).resolve().parents[1]


def catalog_candidates():
    products = ROOT / "connectors/products"
    declarations = json.loads((ROOT / "runtime/src/main/resources/console/connector-catalog.json").read_text())
    history = [json.loads(path.read_text()) for path in products.glob("*/*/docs/connector-evaluation.json")]
    # Preserve source workbook identity after a candidate graduates into a connector.
    workbook = sorted((row for row in declarations + history if row["track"] == "assessment" and "order" in row),
                      key=lambda row: row["order"])
    assert [row["order"] for row in workbook] == list(range(1, len(workbook) + 1))
    return {"assessments": [row["entry"] for row in workbook],
            "roadmap": [row["entry"] for row in declarations if row["track"] == "roadmap"]}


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
    # Imported declarations preserve the workbook order without indexing new catalog-only entries.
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
