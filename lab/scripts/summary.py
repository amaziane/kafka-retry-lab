"""Résume les rapports JUnit (surefire + failsafe) et les mesures de target/lab-results.tsv."""
import glob
import xml.etree.ElementTree as ET
from pathlib import Path

print("# kafka-retry-lab : résultats\n")
print("| Type | Classe | Test | Statut | Durée (s) |")
print("|---|---|---|---|---|")
total = failed = 0
for kind, folder in (("unitaire", "surefire-reports"), ("intégration", "failsafe-reports")):
    for f in sorted(glob.glob(f"target/{folder}/TEST-*.xml")):
        for tc in ET.parse(f).getroot().iter("testcase"):
            total += 1
            status = "PASS"
            for tag in ("failure", "error"):
                el = tc.find(tag)
                if el is not None:
                    status = f"FAIL ({tag}: {(el.get('message') or '')[:150]})"
                    failed += 1
            if tc.find("skipped") is not None:
                status = "SKIPPED"
            print(f"| {kind} | {tc.get('classname').split('.')[-1]} | {tc.get('name')} | {status} | {tc.get('time')} |")
print(f"\n**{total - failed} / {total} tests réussis**\n")

print("## Mesures\n")
print("| Test | Mesure | Valeur |")
print("|---|---|---|")
tsv = Path("target/lab-results.tsv")
if tsv.exists():
    for line in tsv.read_text(encoding="utf-8").splitlines():
        parts = line.split("\t")
        if len(parts) == 3:
            print("| " + " | ".join(p.replace("|", "\\|") for p in parts) + " |")
