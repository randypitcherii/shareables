from unittest.mock import Mock

import pytest
import yaml

from rpw_lakewatch.content_library import export, inspect_rule, summary


@pytest.fixture
def rule():
    return dict(resource='long_lived_token_created', display_name='Databricks - Tokens',
                name='content-library/rules/a', severity='High',
                template={'batch': {'sql': {'query': 'SELECT "${x}%{y}"'}},
                          'schedule': {'enabled': True}, 'content_resource_id': 'a'})


def test_read_only(rule):
    w = Mock()
    rows = [rule, dict(resource='extra', template={'annotations': {'contentPack': 'databricks_audit_v2'}}),
            dict(resource='databricks_extra'), dict(resource='aws_test')]
    w.lakewatch.list_content_library_rules.side_effect = lambda: (Mock(as_dict=lambda: row) for row in rows)
    w.lakewatch.get_content_library_rule.return_value.as_dict.return_value = rule
    report = summary(w)
    assert report['count'] == 3 and rule['resource'] in report['related']
    assert report['other_candidates'] == ['databricks_extra', 'extra']
    w.lakewatch.get_content_library_rule.assert_not_called()
    assert inspect_rule(w, rule['resource']) == rule
    w.lakewatch.get_content_library_rule.assert_called_once_with(rule['name'])
    with pytest.raises(ValueError):
        inspect_rule(w, 'aws_test')


def test_unavailable():
    w = Mock()
    w.lakewatch.list_content_library_rules.side_effect = PermissionError('private')
    assert summary(w) == {'status': 'unavailable', 'error_type': 'PermissionError'}


def test_export(rule):
    hcl = export(rule, 'custom')
    assert 'content_resource_id' not in hcl and 'false' in hcl
    assert '$${x}%%{y}' in hcl and 'var.warehouse_id' in hcl
    assert rule['template']['schedule']['enabled']
    assert yaml.safe_load(export(rule, 'yaml')) == rule['template']
    assert 'id = "rules/abc"' in export(rule, 'import', 'rules/abc')
    with pytest.raises(ValueError):
        export(rule, 'import', rule['name'])
