# Databricks notebook source
import re
dbutils.widgets.text('mode','')
get=dbutils.widgets.get
mode=get('mode')
c,s=get('cr_output_catalog'),get('cr_output_schema')
assert c=='cr_output_catalog' and re.fullmatch(r'output_schema_[0-9]+',s)
here=f'{c}.{s}'
if mode in ('discard','afterwrite'):
    spark.sql(f'CREATE TABLE {here}.scratch AS SELECT 7 AS v')
    assert spark.sql(f'SELECT v FROM {here}.scratch').first()[0]==7
    if mode=='afterwrite': raise ValueError('intentional synthetic failure after write')
    spark.sql(f'DROP TABLE {here}.scratch')
    assert not spark.sql(f'SHOW TABLES IN {here}').collect()
else:
    assert mode in ('persist','later')
    name='main.default.probe_example'
    rows=[]
    def test(label,sql):
        try: rows.append((label,'OK',str(spark.sql(sql).collect())))
        except Exception as e: rows.append((label,'ERROR',str(e)[:1500]))
    if mode=='persist':
        test('create_default',f'CREATE TABLE {name} AS SELECT 7 AS v')
        if rows[-1][1]=='OK': test('control',f'SELECT v FROM {name}')
    else: test('read_default',f'SELECT v FROM {name}')
    spark.createDataFrame(rows,['label','result','detail']).write.saveAsTable(here+'.observations')
