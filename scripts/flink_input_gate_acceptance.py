#!/usr/bin/env python3
"""Actual Flink 2.0 runtime WatermarkValve versus native gate progress traces."""
import hashlib
import json
import pathlib
import random
import subprocess

ROOT = pathlib.Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'
RUNNER = ROOT / 'compatibility/flink-2.0-runner'


def sha(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def main():
    OUT.mkdir(exist_ok=True)
    with (OUT/'input-gate-flink-build.log').open('w') as log:
        subprocess.run(['mvn','-B','-ntp','-f',str(RUNNER/'pom.xml'),'-DskipTests','dependency:build-classpath'],stdout=log,stderr=log,check=True,timeout=600)
    (RUNNER/'target/classes').mkdir(parents=True,exist_ok=True)
    traces = []
    def add(name, channels, events):
        traces.append({'id': name, 'channels': channels, 'events': [{'channel': c, 'kind': kind, 'watermark': w} for c, kind, w in events]})
    add('all-idle-and-lagging-reactivation', 2, [(0,'data',50),(1,'data',100),(1,'idle',None),(0,'idle',None),(0,'data',60),(1,'data',200),(0,'data',210),(1,'data',300)])
    add('unknown-input-and-decreasing-watermarks', 3, [(0,'data',100),(1,'data',50),(2,'idle',None),(1,'data',10),(0,'data',200),(1,'idle',None),(2,'data',20),(0,'data',300),(2,'data',310)])
    add('empty-and-reactivated-progress', 2, [(0,'idle',None),(1,'idle',None),(0,'progress',None),(0,'progress',10),(1,'data',5),(0,'data',20),(1,'data',30)])
    add('maximum-and-negative-time', 2, [(0,'data',-100),(1,'data',-50),(0,'data',-1),(1,'data',-2),(0,'data',9223372036854775806),(1,'data',9223372036854775807),(0,'idle',None),(1,'idle',None)])
    for seed in range(32):
        rng = random.Random(seed)
        channels = 1 + seed % 4
        events = []
        for _ in range(128):
            kind = rng.choice(['data','data','data','progress','idle'])
            events.append((rng.randrange(channels),kind,None if kind=='idle' or rng.randrange(5)==0 else rng.randrange(-100,501)))
        add('seed-'+str(seed), channels, events)
    cases = OUT / 'input-gate-watermark-cases.json'
    cases.write_text(json.dumps(traces,indent=2)+'\n')
    cp = str(RUNNER/'target/classes')+':'+(RUNNER/'target/classpath.txt').read_text().strip()
    source = RUNNER/'src/main/java/dev/lume/GateReference.java'
    subprocess.run(['javac','-cp',cp,'-d',str(RUNNER/'target/classes'),str(source)],check=True,timeout=60)
    reference = OUT/'input-gate-watermark-reference.json'
    subprocess.run(['java','-Xmx512m','-cp',cp,'dev.lume.GateReference',str(cases),str(reference)],check=True,timeout=60)
    binary = ROOT/'target/debug/examples/input_gate_trace'
    native = subprocess.run([str(binary),str(cases)],capture_output=True,text=True,check=True,timeout=20)
    actual = json.loads(native.stdout)
    expected = json.loads(reference.read_text())
    assert expected['flink_version']=='2.0.0' and len(actual)==len(traces)
    for observed,wanted in zip(actual,expected['results'],strict=True):
        assert observed['id']==wanted['id']
        for step,(a,b) in enumerate(zip(observed['outputs'],wanted['outputs'],strict=True)):
            assert a==b,(observed['id'],step,a,b)
    steps = sum(len(t['events']) for t in traces)
    report={'status':'passed','scope':'actual Flink StatusWatermarkValve versus core InputGate on 1..4 channels, idle/reactivation, unknown/decreasing/negative/maximum watermarks; not SQL multi-input deployment or checkpoint protocol equivalence','baseline':'cc017da9ae12ea58d473d730a84d39440ef928a3','flink_version':'2.0.0','binary_sha256':sha(ROOT/'target/debug/lume'),'probe_binary_sha256':sha(binary),'trace_count':len(traces),'compared_progress_steps':steps,'cases_sha256':sha(cases),'reference_sha256':sha(reference),'runner_source_sha256':sha(source),'runner_class_sha256':sha(RUNNER/'target/classes/dev/lume/GateReference.class'),'jars_sha256':{p:sha(p) for p in cp.split(':') if pathlib.Path(p).is_file()}}
    (OUT/'flink-input-gate-acceptance.json').write_text(json.dumps(report,indent=2)+'\n')
    print(len(traces),'traces and',steps,'Watermark/idle states match actual Flink 2.0',flush=True)


if __name__=='__main__':main()
