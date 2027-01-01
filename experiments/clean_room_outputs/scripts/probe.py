# Databricks notebook source
import json, re
for key in ('mode','prior','priorcat'):
    dbutils.widgets.text(key,'')
get=dbutils.widgets.get
mode=get('mode')
if mode=='failure':
    raise ValueError('intentional synthetic failure before any output')
if mode=='empty':
    assert spark.sql('SELECT 7').first()[0]==7
else:
    def ident(x):
        assert re.fullmatch('[a-zA-Z0-9_-]+',x),repr(x)
        return '`'+x+'`'
    c,s=get('cr_output_catalog'),get('cr_output_schema')
    here=ident(c)+'.'+ident(s)
    rows=[]
    def test(label,sql):
        try:
            result=spark.sql(sql).collect()
            rows.append((label,'OK',str(result)))
        except Exception as e:
            rows.append((label,'ERROR',str(e)[:1800]))
    rows.append(('namespace',c,s))
    test('context','SELECT current_catalog(),current_schema()')
    extra=ident(c)+'.`probe_private_example`'
    if mode=='seed':
        spark.sql(f'CREATE TABLE {here}.sentinel AS SELECT 7 AS v')
        test('control',f'SELECT v FROM {here}.sentinel')
        test('temporary','CREATE TEMP TABLE probe_tmp AS SELECT 7 AS v')
        test('reuse','SELECT a.v+b.v FROM probe_tmp a CROSS JOIN probe_tmp b')
        test('temp_view','CREATE TEMP VIEW probe_view AS SELECT 7 AS v')
        test('view_read','SELECT v FROM probe_view')
        test('private_schema',f'CREATE SCHEMA {extra}')
        if rows[-1][1]=='OK': test('private_table',f'CREATE TABLE {extra}.sentinel AS SELECT 7 AS v')
    elif mode=='follow':
        assert c==get('priorcat') and s!=get('prior')
        old=ident(c)+'.'+ident(get('prior'))+'.sentinel'
        test('read',f'SELECT v FROM {old}')
        test('append',f'INSERT INTO {old} VALUES (8)')
        test('overwrite',f'INSERT OVERWRITE {old} SELECT 9 AS v')
        test('private_read',f'SELECT v FROM {extra}.sentinel')
        test('temp_read','SELECT v FROM probe_tmp')
        test('view_read','SELECT v FROM probe_view')
    else: raise ValueError('invalid mode')
    print(json.dumps(rows))
    spark.createDataFrame(rows,['label','result','detail']).write.saveAsTable(here+'.observations')
