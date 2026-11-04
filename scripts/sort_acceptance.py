#!/usr/bin/env python3
"""Beyond-budget ORDER BY, native Workers/UI, and actual sort/commit process death."""
import csv,hashlib,json,os,pathlib,select,signal,subprocess,tempfile,time,urllib.request,urllib.error
ROOT=pathlib.Path(__file__).resolve().parents[1];BIN=str(ROOT/'target/debug/lume');N=30000;MEMORY=4*1024*1024
def main():
    with tempfile.TemporaryDirectory(prefix='lume-sort-') as directory:
        root=pathlib.Path(directory);processes=[];checks=[]
        def start(*args,worker=False):
            p=subprocess.Popen([BIN,*args],cwd=ROOT,stdout=subprocess.PIPE,stderr=open(root/f'p-{len(processes)}.log','w'),text=True);processes.append(p)
            assert select.select([p.stdout],[],[],20)[0],('startup timeout',args);line=p.stdout.readline().strip();prefix='Lume Worker ' if worker else 'Lume Console ';assert line.startswith(prefix),(line,args);return p,line[len(prefix):]
        def stop(p,kill=False):
            if p.poll() is None:p.send_signal(signal.SIGKILL if kill else signal.SIGINT);p.wait(timeout=12)
        def api(url,path,body=None):
            r=urllib.request.Request(url+'/api/v1'+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
            with urllib.request.urlopen(r,timeout=15) as response:return json.load(response)
        def wait(poll,message,seconds=70):
            until=time.monotonic()+seconds
            while time.monotonic()<until:
                value=poll()
                if value:return value
                time.sleep(.02)
            raise AssertionError(message)
        def submit(url,sql):
            session=api(url,'/sql/sessions',{})['id'];r=api(url,'/sql/sessions/'+session+'/statements',{'sql':sql});assert not r.get('error'),r;return r['job_ids'][0]
        def done(url,id):
            j=api(url,'/jobs/'+id);assert j['state']!='failed',j;return j if j['state']=='succeeded' else None
        source=root/'input.csv';records=[];names=['a','中','🦀','\ue000','z'];padding='流🦀'*80
        with source.open('w',newline='') as f:
            writer=csv.writer(f);writer.writerow(['id','k','amount','name','pad'])
            for i in range(N):
                k=None if i%31==0 else i*7919%97-48;v=(10**35+i%10000)*(-1 if i%3==0 else 1);amount=('-' if v<0 else '')+str(abs(v)//100)+f'.{abs(v)%100:02d}';name=names[i%len(names)]
                records.append((i,k,v,amount,name,padding));writer.writerow([i,k,amount,name,padding])
        ordered=sorted(records,key=lambda r:(r[1] is not None,r[1] or 0,-r[2],r[4],r[0]));assert source.stat().st_size>MEMORY*4
        def sql(output,limit=''):
            return f"SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='{MEMORY}'; CREATE TABLE events(id BIGINT,k BIGINT,amount DECIMAL(38,2),name STRING,pad STRING) WITH ('connector'='filesystem','path'='{source}','format'='csv','csv.ignore-first-line'='true');CREATE TABLE output(id BIGINT,k BIGINT,amount DECIMAL(38,2),name STRING,pad STRING) WITH ('connector'='filesystem','path'='{output}','format'='json');INSERT INTO output SELECT * FROM events ORDER BY k,amount DESC,name,id {limit}"
        def verify(output,expected=ordered):
            files=list(output.glob('*.json'));assert len(files)==1,(output,files)
            actual=[json.loads(line) for line in files[0].read_text().splitlines()];assert len(actual)==len(expected)
            for row,record in zip(actual,expected,strict=True):assert row=={'id':str(record[0]),'k':None if record[1] is None else str(record[1]),'amount':record[3],'name':record[4],'pad':record[5]},(row,record[:5])
        try:
            # Real native local, complete-plan Worker, and cross-Worker Arrow.
            for mode in ('local','worker','pipeline'):
                workers=[];worker_urls={};args=['--local']
                if mode!='local':
                    args=['--pipeline'] if mode=='pipeline' else []
                    for _ in range(2 if mode=='pipeline' else 1):
                        p,url=start('worker','--rpc-address','127.0.0.1:0',worker=True);workers.append(p);worker_urls[p.pid]=url;args+=['--worker',url]
                data=root/('data-'+mode);p,url=start('start',*args,'--web-address','127.0.0.1:0','--data-dir',str(data));output=root/('out-'+mode)
                id=submit(url,sql(output));j=wait(lambda:done(url,id),'sorted batch did not finish');verify(output)
                s=j['sort'];assert s and int(s['input_rows'])==N and int(s['output_rows'])==N and int(s['spill_runs'])>4 and int(s['merge_passes'])>0,s
                assert 0<int(s['peak_buffer_bytes'])<=int(s['buffer_budget_bytes'])==MEMORY//4 and int(s['spill_bytes'])>MEMORY and s['active_spill_bytes']=='0',s
                assert j['preview_truncated'] and len(j['rows'])<1000,j['rows'][:1]
                assert not list(data.rglob('*.lsort'))
                if mode=='pipeline':
                    default_output=root/'out-default-budget';default_sql=sql(default_output).replace(f"SET 'lume.memory.limit'='{MEMORY}';",'')
                    default_id=submit(url,default_sql);default_job=wait(lambda:done(url,default_id),'default-budget wide sink result exceeded remote report bounds');verify(default_output)
                    assert default_job['preview_truncated'] and len(json.dumps(default_job['rows']).encode())<2*1024*1024
                    # Valid frozen v4 data with the old, larger sink preview.
                    # Recovery must clip only diagnostics, not published output.
                    location=pathlib.Path(default_job['checkpoints'][-1]['location']);envelope=json.loads(location.read_text());payload=json.loads(envelope['payload'])
                    payload['state']['preview']=[[{'Int':r[0]},'Null' if r[1] is None else {'Int':r[1]},{'Decimal':[r[2],2]},{'String':r[4]},{'String':r[5]}] for r in ordered[:3000]]
                    text=json.dumps(payload,ensure_ascii=False,separators=(',',':'));envelope['payload']=text;envelope['sha256']=hashlib.sha256(text.encode()).hexdigest();location.write_text(json.dumps(envelope,ensure_ascii=False))
                    restored=api(url,'/jobs/restore',{'location':str(location)});replayed=wait(lambda:done(url,restored['job_id']),'legacy wide-preview terminal replay exceeded remote frame limit');assert replayed['preview_truncated'] and len(replayed['rows'])<3000;verify(default_output)
                    subprocess.run(['npm','exec','--','playwright','test','sort.spec.ts','--output',str(root/'browser')],cwd=ROOT/'web/lume-console',env={**os.environ,'LUME_TEST_URL':url,'LUME_SORT_JOB':id},check=True,timeout=60)
                    owner=api(url,'/cluster')['instance_id'];placement=next(x for x in j['placements'] if x['role']=='compute')
                    origin=worker_urls[placement['process_id']]
                    body={'worker_instance':placement['worker_id'],'coordinator_id':'foreign'}
                    request=urllib.request.Request(origin+'/rpc/v4/tasks/'+placement['attempt_id']+'/resources',data=json.dumps(body).encode(),headers={'Content-Type':'application/json'})
                    try:urllib.request.urlopen(request,timeout=5);raise AssertionError('foreign resources reader accepted')
                    except urllib.error.HTTPError as error:assert error.code==409
                    lease_job=submit(url,sql(root/'lease-output'))
                    placements=wait(lambda:(v['placements'] if len((v:=api(url,'/jobs/'+lease_job))['placements'])==2 else None),'lease graph did not start')
                    stop(p,kill=True);until=time.monotonic()+9;observed_active=False
                    while True:
                        active=0;reserved=0
                        for placement in placements:
                            origin=worker_urls[placement['process_id']]
                            body={'worker_instance':placement['worker_id'],'coordinator_id':owner}
                            request=urllib.request.Request(origin+'/rpc/v4/tasks/'+placement['attempt_id']+'/resources',data=json.dumps(body).encode(),headers={'Content-Type':'application/json'})
                            with urllib.request.urlopen(request,timeout=5) as response:assert json.load(response)['version']==4
                        for origin in worker_urls.values():
                            with urllib.request.urlopen(origin+'/rpc/v1/info',timeout=5) as response:info=json.load(response)
                            active+=info['active_tasks'];reserved+=info['reserved_bytes']
                        observed_active|=active>0
                        if active==0 and reserved==0:break
                        assert time.monotonic()<until,'diagnostics queries kept an unowned task alive';time.sleep(.08)
                    assert observed_active,'lease test did not observe an executing task'
                else:
                    limited=root/('limit-'+mode);limit_id=submit(url,sql(limited,'LIMIT 37'));wait(lambda:done(url,limit_id),'LIMIT sort failed');verify(limited,ordered[:37])
                stop(p)
                for w in workers:stop(w)
            checks.append('30,000 wide Unicode/DECIMAL/NULL rows exceed the 4 MiB task setting, spill and merge in local, complete-plan Worker and two-Worker Arrow layouts; physical ordered output is exact and buffers stay within the declared estimate')
            checks.append('LIMIT selects the globally ordered prefix after all input; sink previews truncate by bytes while the complete physical result is retained; Console displays actual Worker sort counters')
            checks.append('v4 diagnostics reject a foreign owner; repeated real diagnostics reads after Coordinator SIGKILL do not renew execution leases or retain Worker reservations')

            for phase in ('spill','merge','decided','committed'):
                data=root/('fault-'+phase);output=root/('out-fault-'+phase);script=root/(phase+'.sql');script.write_text(sql(output))
                fault=subprocess.Popen([str(ROOT/'target/debug/examples/sort_fault'),str(script),str(data),phase],cwd=ROOT,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True);processes.append(fault)
                assert select.select([fault.stdout],[],[],60)[0],phase;assert fault.stdout.readline().startswith('READY '),phase
                assert list(data.rglob('*.lsort')) or phase in ('decided','committed'),phase
                stop(fault,kill=True)
                if phase in ('spill','merge'):
                    assert not list(output.glob('*.json')) and not list(data.rglob('checkpoint-*.json'))
                p,url=start('start','--local','--web-address','127.0.0.1:0','--data-dir',str(data));assert not list(data.rglob('*.lsort')),phase
                if phase in ('spill','merge'):
                    id=submit(url,sql(output));wait(lambda:done(url,id),'batch resubmission failed')
                else:
                    location=next(data.rglob('checkpoint-*.json'));renamed=source.with_suffix('.hidden');source.rename(renamed)
                    try:
                        restored=api(url,'/jobs/restore',{'location':str(location)});wait(lambda:done(url,restored['job_id']),'terminal sorted output restore failed')
                    finally:renamed.rename(source)
                    restored=api(url,'/jobs/restore',{'location':str(location)});wait(lambda:done(url,restored['job_id']),'terminal replay failed')
                verify(output);stop(p)
            checks.append('actual SIGKILL after sorted runs and before final merge leaves no published result; fresh Coordinator safely cleans abandoned default runs and batch resubmission writes one exact ordered file')
            checks.append('actual SIGKILL after final durable decision and after external publish recovers/replays sorted file output once, even while Source is missing; temporary runs are not used as recovery points')

            # Corrupt actual bytes, not a fake decoder return value.
            data=root/'corruption';output=root/'out-corruption';script=root/'corrupt.sql';script.write_text(sql(output))
            fault=subprocess.Popen([str(ROOT/'target/debug/examples/sort_fault'),str(script),str(data),'merge'],cwd=ROOT,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True);processes.append(fault)
            assert select.select([fault.stdout],[],[],60)[0];assert fault.stdout.readline().startswith('READY ')
            run=next(data.rglob('*.lsort'));raw=bytearray(run.read_bytes());raw[20]^=1;run.write_bytes(raw);fault.stdin.write('continue\n');fault.stdin.flush();_,stderr=fault.communicate(timeout=60)
            assert fault.returncode!=0 and 'checksum mismatch' in stderr,stderr
            assert not list(output.glob('*.json')) and not list(data.rglob('checkpoint-*.json')) and not list(data.rglob('*.lsort'))
            checks.append('an actual sorted-run frame is corrupted before merge; checksum failure prevents Final decision and physical publish, and owned temporary files are removed')
            data=root/'missing-run';output=root/'out-missing';script=root/'missing.sql';script.write_text(sql(output))
            fault=subprocess.Popen([str(ROOT/'target/debug/examples/sort_fault'),str(script),str(data),'merge'],cwd=ROOT,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True);processes.append(fault)
            assert select.select([fault.stdout],[],[],60)[0];assert fault.stdout.readline().startswith('READY ')
            next(data.rglob('*.lsort')).unlink();fault.stdin.write('continue\n');fault.stdin.flush();_,stderr=fault.communicate(timeout=60)
            assert fault.returncode!=0 and 'Io' in stderr,stderr
            assert not list(output.glob('*.json')) and not list(data.rglob('checkpoint-*.json')) and not list(data.rglob('*.lsort'))
            checks.append('removing a real sorted run produces an I/O failure before Final publication and cleans the remaining owned runs')
            report={'status':'passed','scope':'budgeted batch ORDER BY and four-way spill merge on current single-Compute layouts; not distributed blocking Shuffle, Stage recovery, Join or streaming sort checkpoints','input_bytes':source.stat().st_size,'memory_setting':MEMORY,'rows':N,'checks':checks};(ROOT/'test-results/sort-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
        finally:
            for p in reversed(processes):stop(p)
if __name__=='__main__':main()
