"""Tests for the user rules API (Tosca trigger rules)"""
import importlib
import sys
import types
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from flask import Flask

PKG_DIR = Path(__file__).resolve().parents[1] / 'grq2'
RULE_ID = 'test-rule-id'


def _package(name, path):
    """Empty package, so importing a submodule skips the real __init__.py (settings.cfg, ES clients)"""
    module = types.ModuleType(name)
    module.__path__ = [str(path)]
    return module


@pytest.fixture(params=['api_v01', 'api_v02'])
def api(request, monkeypatch):
    """Test client for one API version, with the user rules index mocked"""
    version = request.param
    app = Flask('grq2')
    app.config.update(HYSDS_IOS_INDEX='hysds_ios-grq', JOB_SPECS_INDEX='job_specs', USER_RULES_INDEX='user_rules-grq')
    mozart_es = MagicMock()
    mozart_es.get_by_id.return_value = {'found': True}

    grq2 = _package('grq2', PKG_DIR)
    grq2.app = app
    grq2.mozart_es = mozart_es
    stubs = {
        'grq2': grq2,
        'grq2.services': _package('grq2.services', PKG_DIR / 'services'),
        f'grq2.services.{version}': _package(f'grq2.services.{version}', PKG_DIR / 'services' / version),
    }
    for name, module in stubs.items():
        monkeypatch.setitem(sys.modules, name, module)
    service = importlib.import_module(f'grq2.services.{version}.service')
    importlib.import_module(f'grq2.services.{version}.user_rules')
    app.register_blueprint(service.services)
    yield app.test_client(), f'{service.services.url_prefix}/grq/user-rules', mozart_es

    # drop the modules bound to this test's app and mock, so the next test imports them again
    for name in [n for n in sys.modules if n.startswith(f'grq2.services.{version}.')]:
        del sys.modules[name]


def _updated_doc(mozart_es):
    return mozart_es.update_document.call_args.kwargs['body']['doc']


@pytest.mark.parametrize('priority', [0, 1, 9])
def test_update_saves_priority(api, priority):
    client, url, mozart_es = api
    res = client.put(url, json={'id': RULE_ID, 'priority': priority})
    assert res.status_code == 200, res.json
    assert _updated_doc(mozart_es)['priority'] == priority


def test_update_without_priority_keeps_it(api):
    client, url, mozart_es = api
    res = client.put(url, json={'id': RULE_ID, 'enabled': False})
    assert res.status_code == 200, res.json
    assert 'priority' not in _updated_doc(mozart_es)
