"""Read-only discovery and local export. Never feed exports to the bundle upsert."""
import argparse
import json
import re
from copy import deepcopy

import yaml
from databricks.sdk import WorkspaceClient

# Editorial topic matches, not claims of identical predicates or signal volume.
OVERLAP = {
    'long_lived_token_created': ['pat_created_long_lived'],
    'attempted_login_from_denied_ip': ['credential_use_from_denied_ip'],
    'acl_controls_disabled': ['ip_access_list_weakened'],
    'configuration_changes_workspace_level': ['restrict_workspace_admins_disabled', 'ip_access_list_edited'],
}


def is_databricks(row):
    pack = row.get('template', {}).get('annotations', {}).get('contentPack', '')
    return (pack.lower().startswith('databricks') or
            row.get('display_name', '').startswith('Databricks - ') or
            row.get('resource', '').lower().startswith('databricks_'))


def discover(w):
    # The SDK iterates all pages. List rows need not contain annotations.
    return [row for item in w.lakewatch.list_content_library_rules()
            if is_databricks(row := item.as_dict())]


def summary(w):
    try:
        names = sorted(row['resource'] for row in discover(w))
        return {'status': 'ok', 'count': len(names),
                'related': {n: OVERLAP[n] for n in names if n in OVERLAP},
                'other_candidates': [n for n in names if n not in OVERLAP]}
    except Exception as exc:
        # Discovery is advisory, even during initial setup before Beta is enabled.
        return {'status': 'unavailable', 'error_type': type(exc).__name__}


def inspect_rule(w, key):
    matches = [r for r in discover(w) if key in (r['resource'], r.get('name'), r.get('content_resource_id'))]
    if len(matches) != 1:
        raise ValueError('Expected one Databricks rule; use its resource or library name')
    return w.lakewatch.get_content_library_rule(matches[0]['name']).as_dict()


def literal(value):
    # Encode multiline strings and nested objects without evaluating template directives.
    encoded = json.dumps(json.dumps(value), ensure_ascii=False)
    return 'jsondecode(' + encoded.replace('${', '$${').replace('%{', '%%{') + ')'


def export(rule, mode, installed=None):
    if mode == 'yaml':
        return yaml.safe_dump(rule['template'], sort_keys=False)
    if mode == 'import':
        if not re.fullmatch(r'rules/[a-zA-Z0-9_-]+', installed or ''):
            raise ValueError('Use the installed rules/<id>, not content-library/rules/<id>')
        return f'import {{\n  to = databricks_lakewatch_rule.installed\n  id = "{installed}"\n}}\n'
    spec = deepcopy(rule['template'])
    for key in ('catalog_name', 'schema_name', 'content_resource_id', 'annotations', 'rule_name'):
        spec.pop(key, None)
    spec['severity'] = rule['severity']
    spec.setdefault('schedule', {})['enabled'] = False
    lines = ['resource "databricks_lakewatch_rule" "custom" {',
             '  catalog_name = var.catalog', '  schema_name = var.schema',
             '  rule_name = ' + literal('custom_' + rule['resource'])]
    if 'batch' in spec:
        batch = literal(spec.pop('batch'))
        lines.append(f'  batch = merge({batch}, {{ warehouse_id = var.warehouse_id }})')
    for key, value in spec.items():
        if not re.fullmatch('[a-z_]+', key):
            raise ValueError('Unexpected template field')
        lines.append(f'  {key} = {literal(value)}')
    return '\n'.join(lines + ['}', ''])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('resource', nargs='?')
    parser.add_argument('--format', choices=['yaml', 'custom', 'import'], default='yaml')
    parser.add_argument('--installed')
    args = parser.parse_args()
    w = WorkspaceClient()
    if args.resource:
        print(export(inspect_rule(w, args.resource), args.format, args.installed), end='')
    else:
        print(json.dumps(summary(w), indent=2))


if __name__ == '__main__':
    main()
