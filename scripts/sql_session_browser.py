#!/usr/bin/env python3
"""Real Console session closure, idle expiry and lost SQL receipts."""
import hashlib,json,os,pathlib,subprocess,tempfile
from sql_session_acceptance import ROOT,BIN,Owned,wait
RECON=r'''
const {chromium}=require('playwright');(async()=>{const browser=await chromium.launch({headless:true});try{const page=await browser.newPage();await page.addInitScript(id=>sessionStorage.setItem('lume.sql-session.v1',id),process.env.LUME_SESSION_ID);await page.goto(process.env.LUME_TEST_URL);const region=page.getByRole('region',{name:'SQL 会话',exact:true});await region.waitFor();console.log('Rendered SQL session controls:',await region.innerText());await page.screenshot({path:'../../test-results/console-session-initial.png',fullPage:true});}finally{await browser.close();}})().catch(e=>{console.error(e);process.exitCode=1;});
'''
def main():
 checks=[]
 with tempfile.TemporaryDirectory(prefix='lume-session-browser-') as tmp:
  root=pathlib.Path(tmp)
  for mode in ['manual','lost','expiry']:
   f=Owned(root/mode,'whole')
   try:
    f.coordinator(ttl=4000 if mode=='expiry' else None);sid,instance,sql,receipt,job=f.scenario()
    env={**os.environ,'LUME_TEST_URL':f.url,'LUME_SESSION_MODE':mode,'LUME_SESSION_ID':sid,'LUME_SESSION_JOB':job}
    if mode=='manual':subprocess.run(['node','-e',RECON],cwd=ROOT/'web/lume-console',env=env,check=True,timeout=25)
    subprocess.run(['npm','exec','--','playwright','test','sql-session.spec.ts','--output',str(ROOT/'test-results'/('session-browser-'+mode))],cwd=ROOT/'web/lume-console',env=env,check=True,timeout=60)
    closed=f.api('/sql/sessions/'+sid);assert closed['state']=='closed' and closed['tables']==[],closed
    assert closed['close_reason']==('idle_timeout' if mode=='expiry' else 'manual')
    assert f.api('/jobs/'+job)['state']=='running';assert len(f.jobs())==(3 if mode=='lost' else 2)
    assert f.api('/sql/sessions/'+sid+'/statements',{'sql':sql},key='original',instance=instance,status=400)['id']==receipt['id']
    f.finish(job);checks.append({'case':mode,'original_session':sid,'closed':closed,'job':job,'idle_workers':f.idle()})
    print('Console session',mode,'passed',flush=True)
   finally:f.cleanup()
 (ROOT/'test-results/sql-session-browser.json').write_text(json.dumps({'status':'passed','binary_sha256':hashlib.sha256(BIN.read_bytes()).hexdigest(),'checks':checks},indent=2)+'\n')
if __name__=='__main__':main()
