#!/usr/bin/env python3
"""Check normal (not test-only) dependency direction using Cargo metadata."""
import json
import pathlib
import re
import shutil
import subprocess
root=pathlib.Path(__file__).resolve().parents[1]
cargo=shutil.which('cargo') or str(pathlib.Path.home()/'.cargo/bin/cargo')
metadata=json.loads(subprocess.check_output([cargo,'metadata','--format-version','1','--no-deps','--offline'],cwd=root))
packages={p['name']:p for p in metadata['packages']}
allowed={'lume-core':set(),'lume-application':{'lume-core'},'lume-sql':{'lume-core','lume-application'},'lume-cluster':{'lume-core','lume-application','lume-engine','serde','serde_json','tokio','axum','reqwest','sha2','arrow'}}
for name,deps in allowed.items():
 actual={d['name'] for d in packages[name]['dependencies'] if d['kind']!='dev'}
 assert actual<=deps,(name,actual-deps)
graph={name:{d['name'] for d in package['dependencies'] if d['kind']!='dev' and d['name'] in packages}for name,package in packages.items()}
def visit(name,path):
 assert name not in path,f'dependency cycle: {path+[name]}'
 for child in graph[name]:visit(child,path+[name])
for name in packages:visit(name,[])
assert not any('lume-cluster' in graph[name] for name in ('lume-core','lume-application','lume-sql','lume-engine'))
assert all('datafusion' not in d['name'] for name,p in packages.items() if name!='lume-compute-datafusion' for d in p['dependencies'] if d['kind']!='dev')
print('Architecture passed: framework-free domain, inward application and parser dependencies, no normal dependency cycles.')

api_source=(root/'crates/lume-cli/src/api.rs').read_text()
for forbidden in ('LocalRuntime','spawn_blocking','struct JobRecord','struct Registry'):
 assert forbidden not in api_source, f'HTTP adapter owns lifecycle implementation: {forbidden}'
assert 'pub struct JobService' in (root/'crates/lume-application/src/service.rs').read_text()
print('HTTP boundary passed: lifecycle and scheduling are owned by application use cases.')

# Enforce the direction inside the initially consolidated engine crate as well.
# Production sibling references use crate-qualified paths; a new dependency
# requires an explicit architecture decision instead of an unnoticed cycle.
engine=root/'crates/lume-engine/src'
module_allowed={
 'execution_options':set(),
 'decimal':set(),
 'scalar':{'decimal'},
 'wire':set(),
 'plan_wire':{'wire','change_graph'},
 'broadcast':{'columnar','join','materialize','shuffle_io','storage'},
 'rel_stage':{'broadcast','columnar','materialize','relational_state','source','shuffle_io','storage','task_input','wire','plan_wire','join','checkpoint'},
 'relational_state':{'source'},
 'materialize':{'aggregate','columnar','shuffle_io','task_input'},
 'join':{'aggregate','columnar','materialize','scalar','shuffle_io'},
 'relational':{'columnar','join','materialize','relational_state','shuffle_io','source','storage','task_input'},
 'columnar':{'scalar'},
 'storage':{'columnar'},
 'computed':{'columnar','scalar'},
 'genesis':{'source','storage','wire','plan_wire'},
 'input':{'columnar','scalar'},
 'kafka':{'columnar','input','computed'},
 'source':{'columnar','scalar','input','storage','kafka','computed'},
 'task_input':{'source','relational_state','stream_state','stream_join'},
 'stream_state':{'source'},
 'stream_join':{'columnar','scalar','state','state_memory','state_row','wire'},
 'state_memory':set(),
 'state_row':set(),
 'change_tally':{'columnar','wire'},
 'change_ledger':{'columnar','state','state_memory','wire'},
 'change_task_wire':{'change_graph','wire'},
 'change_task_sources':{'genesis','source','stream_state'},
 'change_task_checkpoint':{'plan_wire','change_graph','change_task_wire','columnar','file_staging','sink','storage','stream_state','wire','state'},
 'sql_change_task':{'task_input','execution_options','change_task','change_task_checkpoint','change_task_wire','checkpoint','columnar','plan_wire','wire'},
 'change_task_input':{'change_task_sources','source','stream_state','task_input'},
 'change_record':{'wire'},
 'change_stages_output':{'change_graph','change_record','change_task_checkpoint','columnar','file_staging','sink','state_row','storage'},
 'change_stages_commit':{'change_stages_checkpoint','change_stages_output','change_task_checkpoint','columnar','storage'},
 'change_stages_checkpoint':{'change_stages','change_stages_output','change_graph','change_task_checkpoint','change_task_wire','columnar','storage','stream_state','state','wire'},
 'change_task':{'change_record','change_task_input','task_input','execution_options','change_graph','change_task_checkpoint','change_task_sources','change_task_wire','columnar','sink','storage','wire'},
 'change_batch':{'columnar','state_row','ipc'},
 'change_stages':{'change_graph','columnar'},
 'keyed_sql_commit':{'keyed_sql_checkpoint','change_task_checkpoint','columnar','storage'},
 'keyed_sql_checkpoint':{'change_graph','change_stages_checkpoint','change_stages_output','change_task_checkpoint','columnar','keyed_cut','keyed_merge','keyed_plan','keyed_stages','state','storage','stream_state','wire'},
 'keyed_cut':{'change_graph','state','columnar','wire'},
 'keyed_plan':{'keyed_cut','change_graph','columnar','scalar','state_row'},
 'keyed_router':{'keyed_cut','keyed_plan','change_graph','change_ledger','change_tally','columnar','state_row'},
 'keyed_owner':{'keyed_cut','keyed_plan','change_graph'},
 'keyed_merge':{'keyed_cut','keyed_plan','change_graph','state_row'},
 'keyed_stage':{'keyed_cut','keyed_plan','change_graph','change_ledger','change_tally','columnar','scalar','state_row'},
 'keyed_stages':{'change_graph','columnar','keyed_stage'},
 'change_graph':{'change_tally','change_ledger','columnar','scalar','state','state_row','wire','retract_join','retract_aggregate'},
 'retract_join':{'columnar','scalar','state','state_memory','state_row','wire'},
 'stream_join_input':{'columnar','source','stream_join','stream_state','task_input'},
 'stream_input':{'columnar','genesis','stream_map','source','stream_state','task_input'},
 'stream_map':{'columnar','scalar'},
 'ipc':{'input'},
 'shuffle_io':{'columnar','ipc'},
 'shuffle':{'columnar','source','storage','task_input','wire','shuffle_io','plan_wire'},
 'batch_compute':{'materialize','aggregate','columnar','partitioned_shuffle','shuffle','shuffle_io','source','task_input','wire'},
 'partitioned_shuffle':{'columnar','shuffle','shuffle_io','source','storage','task_input','wire'},
 'sort':{'columnar','scalar'},
 'state':{'columnar','storage'},
 'aggregate_expr':set(),
 'aggregate':{'scalar','columnar','wire','state','aggregate_expr'},
 'retract_aggregate_math':{'decimal','scalar'},
 'retract_aggregate':{'aggregate_expr','columnar','scalar','state','state_memory','state_row','wire','retract_aggregate_math'},
 'kafka_sink':{'columnar','scalar','storage'},
 'file_staging':{'columnar','maintenance_log'},
 'file_cleanup':{'checkpoint','columnar','file_staging','maintenance_log','retention','sink','storage'},
 'sink':{'columnar','scalar','storage','kafka_sink','file_staging'},
 'checkpoint':{'plan_wire','relational_state','stream_state','stream_join','columnar','sink','source','wire','aggregate','state','storage'},
 'maintenance_log':{'storage','columnar'},
 'disposal':{'checkpoint','columnar','maintenance_log','retention','sink','storage'},
 'retention':{'checkpoint','columnar','sink','maintenance_log'},
}
engine_graph={}
runtime_names=set(re.findall(r'\b(?:fn|struct|enum|trait)\s+(\w+)',(engine/'lib.rs').read_text()))
for name,allowed_modules in module_allowed.items():
 source=(engine/f'{name}.rs').read_text()
 references=set(re.findall(r'\bcrate::(\w+)',source))
 assert not references & runtime_names,(name,'depends on runtime composition',references & runtime_names)
 for use in re.finditer(r'\buse\s+crate::\{',source):
  depth=1
  cursor=use.end()
  start=cursor
  while cursor<len(source) and depth:
   char=source[cursor]
   if char=='{':depth+=1
   elif char=='}':depth-=1
   if (depth==1 and char==',') or depth==0:
    first=re.match(r'\s*(\w+)',source[start:cursor])
    if first:references.add(first.group(1))
    start=cursor+1
   cursor+=1
 dependencies=(references & module_allowed.keys())-{name}
 assert dependencies<=allowed_modules,(name,'forbidden internal dependencies',dependencies-allowed_modules)
 assert not re.search(r'\bsuper::(?:'+ '|'.join(module_allowed)+r')\b',source),(name,'use crate-qualified sibling references')
 engine_graph[name]=dependencies
def visit_engine(name,path):
 assert name not in path,f'engine module dependency cycle: {path+[name]}'
 for child in engine_graph[name]:visit_engine(child,path+[name])
for name in engine_graph:visit_engine(name,[])
print('Engine modules passed: shared persistence/input, state/compute adapters and checkpoint coordination form an acyclic dependency graph.')

# Control, data and versioned DTO modules also have an explicit dependency DAG.
cluster=root/'crates/lume-cluster/src'
cluster_allowed={
 'admission_wire':{'protocol','stage_wire'},
 'admission':{'keyed_wire','admission_wire','protocol','stage_wire'},
 'protocol':set(),
 'client':{'change_wire','rel_time_wire','protocol'},
 'channel':{'protocol','client'},
 'barrier':{'channel'},
 'multi_wire':{'channel','protocol'},
 'rel_time_wire':{'protocol'},
 'change_wire':{'protocol'},
 'change_channel':{'channel','multi_wire'},
 'keyed_runtime':{'admission_wire','client','keyed_wire','protocol','stage_heartbeat','stage_wire'},
 'keyed_host':{'change_channel','hash_channel','keyed_control','keyed_io','keyed_wire','stage_input'},
 'keyed_source':{'channel','keyed_control','keyed_io','keyed_wire','multi_wire'},
 'keyed_owner_task':{'hash_channel','keyed_control','keyed_io','keyed_wire'},
 'keyed_io':{'channel','client','keyed_control','keyed_wire'},
 'keyed_control':{'channel','change_channel','hash_channel','keyed_wire','protocol'},
 'keyed_wire':{'multi_wire','channel','protocol'},
 'hash_channel':{'channel'},
 'stage_source':{'channel','multi_wire'},
 'stage_wire':{'channel','protocol'},
 'stage_heartbeat':{'stage_wire','protocol'},
 'stage_task':{'channel','change_channel','client','multi_wire','stage_compute','stage_wire','protocol'},
 'staged_runtime':{'admission_wire','client','channel','protocol','stage_wire','stage_compute','stage_heartbeat'},
 'stage_input':{'keyed_wire','change_channel','channel','stage_source','stage_wire'},
 'stage_compute':{'change_channel','stage_input','stage_wire','protocol'},
 'multi_source':{'channel','multi_wire'},
 'multi_input':{'channel','client','multi_wire'},
 'pipeline':{'protocol','client','channel','stage_handle','multi_runtime'},
 'stage_handle':{'protocol','client','channel'},
 'multi_runtime':{'rel_time_wire','protocol','client','channel','multi_wire','stage_handle'},
 'journal':set(),
 'retirement':{'client','protocol','journal','admission_wire'},
 'control_wire':{'journal','protocol'},
 'explain_wire':set(),
 'sql_wire':{'client','control_wire','journal','explain_wire'},
 'durable_store':{'client','protocol','journal','control_wire','sql_wire'},
 'durable':{'keyed_runtime','client','pipeline','staged_runtime','durable_store','protocol','retirement'},
 'parallel_wire':{'journal','protocol'},
 'batch_fanout':{'batch_store','client','parallel_wire','protocol'},
 'batch_store':{'protocol','client','journal','parallel_wire','rel_store'},
 'rel_store':{'journal','protocol','client'},
 'rel_runtime':{'client','rel_store','retirement','protocol'},
 'batch':{'protocol','client','batch_store','batch_fanout','rel_store','rel_runtime'},
 'worker':{'keyed_wire','keyed_control','keyed_io','keyed_host','keyed_source','keyed_owner_task','admission','admission_wire','stage_wire','stage_task','change_channel','change_wire','rel_time_wire','protocol','client','channel','barrier','multi_wire','multi_source','multi_input'},
}
cluster_graph={}
for name,allowed_modules in cluster_allowed.items():
 source=(cluster/f'{name}.rs').read_text()
 references=set(re.findall(r'\bcrate::(\w+)',source))
 for use in re.finditer(r'\buse\s+crate::\{',source):
  depth=1;cursor=use.end();start=cursor
  while cursor<len(source) and depth:
   char=source[cursor]
   if char=='{':depth+=1
   elif char=='}':depth-=1
   if (depth==1 and char==',') or depth==0:
    first=re.match(r'\s*(\w+)',source[start:cursor])
    if first:references.add(first.group(1))
    start=cursor+1
   cursor+=1
 dependencies=(references & cluster_allowed.keys())-{name}
 assert dependencies<=allowed_modules,(name,'forbidden cluster dependencies',dependencies-allowed_modules)
 cluster_graph[name]=dependencies

def visit_cluster(name,path):
 assert name not in path,f'cluster module cycle: {path+[name]}'
 for child in cluster_graph[name]:visit_cluster(child,path+[name])
for name in cluster_graph:visit_cluster(name,[])
print('Cluster modules passed: protocol, HTTP, data transport, Barrier input and deployment composition are acyclic.')
