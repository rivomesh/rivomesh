"""Retain evidence only after Chrome downloaded a matching live query result."""
import argparse
import os
import csv
import hashlib
import json
import shutil
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "fixtures/workspace"))
from cancel_live import MPP
from workspace_batch import HERE, CASES, digest, version, fixture_digest

from workspace_browser_profiles import CASES_UI, NATIVE_EXPORT, browser_checks


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("jar","chrome","batch","output"):
        parser.add_argument(name,type=Path)
    parser.add_argument("product",choices=CASES_UI)
    args = parser.parse_args()
    product = args.product
    artifact = digest(args.jar)
    script, _ = CASES_UI[product]
    native = json.loads((args.batch/(product+".json")).read_text())
    image = MPP[product][0] if product in MPP else CASES[product][1]
    def service_identity():
        value = version(image, args.jar)
        if product in MPP:
            return MPP[product][1]+" "+value.split("@")[1]
        if product == "OSCAR":
            driver = Path(os.environ["RIVOMESH_OSCAR_DRIVER"]).resolve(strict=True)
            value += f" driver={driver.name}@sha256:{digest(driver)}"
        return value
    identity = service_identity()
    if native["artifact"]!=artifact or native["version"]!=identity:
        raise ValueError("Artifact or service differs from live batch")
    browser = HERE.parents[1]/"ui/browser-editor-profiles.mjs"
    def identity_hashes():
        return dict(artifact=digest(args.jar), sources=fixture_digest(), browser=digest(browser),
                    chromium=digest(browser.with_name("chromium.mjs")), executable=digest(args.chrome))
    hashes = identity_hashes()
    command = [sys.executable,"-E",HERE/script,args.jar]
    if product in MPP:
        command=[sys.executable,"-E",HERE.parents[1]/script,args.jar,"--product",product,"--browser"]
    elif script in ("compatible_matrix.py","pg_grid_matrix.py"):
        command.extend([product,"--browser"])
    elif product == "OSCAR":
        command.extend([os.environ["RIVOMESH_OSCAR_DRIVER"], "--browser"])
    elif script in ("mysql.py","tidb.py","oceanbase.py","mariadb.py","percona.py"):
        command.append("--browser")
    env = os.environ.copy()
    if product in NATIVE_EXPORT:
        env['RM_EXPORT_CHROME']=str(args.chrome)
        if script=='native_export.py':
            command.append(product)
    else:
        command.append(args.chrome)
    log = subprocess.check_output(command,env=env,timeout=480)
    actions,markers = browser_checks(product)
    if not set(markers)<=set(log.decode().splitlines()) or hashes!=identity_hashes() or service_identity()!=identity:
        raise ValueError("Incomplete or mismatched browser evidence")
    args.output.mkdir(parents=True,exist_ok=False)
    shutil.copyfile(args.batch/"inventory.txt",args.output/"inventory.txt")
    common = dict(product=product,version=identity,artifact=artifact,topology=("isolated single node" if product in NATIVE_EXPORT else native["topology"])+", Chrome",
                  reference=product+"-browser.json")
    report = dict(**common,actions=actions,fixture=script,assertions=markers,
                  hashes=hashes,log_sha256=hashlib.sha256(log).hexdigest())
    (args.output/common["reference"]).write_text(json.dumps(report,indent=2)+"\n")
    with (args.output/"evidence.csv").open("x",newline="") as stream:
        writer = csv.DictWriter(stream,fieldnames="product action state version artifact topology reference".split())
        writer.writeheader()
        for action in report["actions"]:
            writer.writerow(dict(**common,action=action,state="READ_ONLY"))
    print("PASS",product)


if __name__=="__main__":
    main()
