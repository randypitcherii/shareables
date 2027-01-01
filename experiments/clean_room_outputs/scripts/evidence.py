"""Check one seven-run capture locally and retain only allowlisted findings."""
import json
import re
import sys
from pathlib import Path


def require(ok, message):
    if not ok:
        raise ValueError(message)


def collect(folder):
    def read(name):
        return json.loads((folder / name).read_text())

    def rows(name):
        raw = read(name + '.sql')
        require(raw['status']['state'] == 'SUCCEEDED', name)
        return raw['result']['data_array']

    ids = dict(re.findall(r'^- \[(\w+)\].*task (\d+)$', (folder / 'README.md').read_text(), re.M))
    runs = read('events')['runs']
    by_task = {str(r['collaborator_job_run_info']['collaborator_task_run_id']): r for r in runs}
    require(len(runs) == len(ids) == 7 and set(ids.values()) == set(by_task), 'task mapping')
    visible = read('visible')
    require(len(visible) == len(set(visible)) == 3, 'visible schemas')
    output = {}
    for mode in ('seed', 'follow', 'persist', 'empty', 'discard', 'failure', 'afterwrite'):
        r = by_task[ids[mode]]
        status = r['task_run_state']['result_state']
        require(status == ('FAILED' if mode in ('failure', 'afterwrite') else 'SUCCESS'), mode)
        info = r['output_info']
        published = mode in ('seed', 'follow', 'persist')
        output[mode] = {'state': status, 'published': published}
        if not published:
            require(not info, mode)
            continue
        schema = info['output_schema_name']
        visible.remove(schema)
        ttl = info['output_schema_expiration_time'] - r['start_time'] - r['run_duration']
        require(ttl == 30 * 86400000, 'expiration')
        output[mode]['scheduled_days'] = 30
    observations = {}
    for mode in ('seed', 'follow', 'persist'):
        observations[mode] = {k: (state, detail) for k, state, detail in rows(mode)}
    first = observations['seed']
    second = observations['follow']
    for mode in ('seed', 'follow'):
        schema = by_task[ids[mode]]['output_info']['output_schema_name']
        require(observations[mode]['namespace'] == ('cr_output_catalog', schema), 'schema mapping')
    require(rows('control') == rows('post') == [['7']], 'outside reads')
    require(first['control'] == ('OK', '[Row(v=7)]'), 'seed read')
    require(first['temporary'][0] == first['temp_view'][0] == 'OK', 'creation')
    require(first['reuse'] == ('OK', '[Row(a.v+b.v=14)]') and first['view_read'] == ('OK', '[Row(v=7)]'), 'reuse')
    for key in ('read', 'append', 'overwrite'):
        state, detail = second[key]
        require(state == 'ERROR' and all(x in detail for x in ('USE SCHEMA', first['namespace'][1], '42501')), key)
    for key in ('temp_read', 'view_read'):
        require(second[key][0] == 'ERROR' and 'TABLE_OR_VIEW_NOT_FOUND' in second[key][1], key)
    require(first['private_schema'][0] == 'ERROR' and 'does not have CREATE SCHEMA' in first['private_schema'][1], 'private schema')
    require('SCHEMA_NOT_FOUND' in observations['persist']['create_default'][1], 'default')
    early = read('early.sql')['status']
    require(early['sql_state'] == '42501' and 'read-only' in early['error']['message'], 'early drop')
    return {'runs': output, 'central_quota_slots': None, 'same_run': {'temp_table_join': 14, 'temp_view': 7},
            'workspace_before_after': [7, 7], 'later_run': {'select_insert_overwrite': '42501 USE SCHEMA',
            'temp_table_and_view': 'TABLE_OR_VIEW_NOT_FOUND'}, 'create_schema': 'CREATE SCHEMA denied',
            'main.default': 'SCHEMA_NOT_FOUND', 'drop_schema_restrict': '42501 read-only'}


if __name__ == '__main__':
    print(json.dumps(collect(Path(sys.argv[1])), indent=2))
