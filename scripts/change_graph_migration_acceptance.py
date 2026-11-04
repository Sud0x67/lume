#!/usr/bin/env python3
"""Exercise an actual historical v1 aggregate writer against the v2 reader."""
import hashlib,json,subprocess
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1];OUT=ROOT/'test-results'
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def main():
    writer=OUT/'retract-aggregate-v1-writer';reader=ROOT/'target/debug/examples/retract_aggregate_migrate';folder=OUT/'change-graph-migration';folder.mkdir(exist_ok=True)
    case=json.loads((ROOT/'compatibility/retract-aggregate-cases.json').read_text())[0];case['events']=case['events'][:2];source=folder/'case.json';source.write_text(json.dumps([case],indent=2)+'\n')
    native=folder/'v1-report.json';subprocess.run([str(writer),str(source),str(folder/'old-state'),str(native)],cwd=ROOT,check=True,timeout=60);before=json.loads(native.read_text());cut=next(c['snapshot'] for c in before['checks'] if c['prefix']==2 and c['initial_backend']=='Memory');assert cut['version']==1
    meta=folder/'v1-cut.json';meta.write_text(json.dumps(cut,indent=2)+'\n');old_hash=sha(cut['state']['path']);result=folder/'migration.json'
    subprocess.run([str(reader),str(source),str(meta),str(folder/'new-state'),str(result)],cwd=ROOT,check=True,timeout=60);migration=json.loads(result.read_text());assert migration['migrated']['version']==migration['after']['version']==2 and migration['migrated']['rows']==2 and migration['after']['rows']==1
    assert sha(cut['state']['path'])==old_hash==cut['state']['sha256']
    report={'status':'passed','binary_sha256':sha(ROOT/'target/debug/lume'),'writer_sha256':sha(writer),'reader_sha256':sha(reader),'case_sha256':sha(source),'v1_file_unchanged':True,'migration':migration}
    (OUT/'change-graph-migration-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print('Actual v1 writer -> v2 reader: immutable old file retained, new cut restored and exact duplicate retraction passed')
if __name__=='__main__':main()
