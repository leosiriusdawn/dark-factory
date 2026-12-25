"""The audit's config section: inert by default, PRD bounds, fixed models, loopback Opus, env-var credentials."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from fused_memory.config.reload import RELOADABLE_FIELDS
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.config.triage_audit import (
    AstraRouteConfig,
    OpusRouteConfig,
    TriageAuditConfig,
)


class TestDefaults:
    def test_the_section_is_reachable_and_inert(self):
        section = FusedMemoryConfig().triage_audit

        assert section == TriageAuditConfig()
        assert section.enabled is False
        assert section.opus.configured is False
        assert section.astra.configured is False

    def test_the_defaults_carry_the_prd_bounds(self):
        section = TriageAuditConfig()

        assert section.daily_call_cap == 500
        assert section.in_flight == 1
        assert section.pending_capacity == 2000
        assert section.throttle_floor_seconds == 60.0
        assert section.latch_after_failures == 5
        assert section.receipt_deadline_hours == 72.0
        assert section.call_timeout_seconds > 0
        assert section.renderer_timeout_seconds > 0
        assert section.run_deadline_seconds > 0
        assert section.renderer_version == 1
        assert section.answer_fault_limit == 3

    def test_no_field_can_substitute_a_model(self):
        for model in (TriageAuditConfig, OpusRouteConfig, AstraRouteConfig):
            assert not any('model' in name for name in model.model_fields), model
        with pytest.raises(ValidationError, match='model'):
            OpusRouteConfig.model_validate({'model': 'claude-sonnet-fallback'})

    def test_extra_keys_are_refused(self):
        with pytest.raises(ValidationError, match='surprise'):
            TriageAuditConfig.model_validate({'surprise': 1})
        with pytest.raises(ValidationError, match='fallback_model'):
            AstraRouteConfig.model_validate({'fallback_model': 'gpt-mini'})

    def test_the_section_is_restart_only(self):
        assert not any(path.startswith('triage_audit') for path in RELOADABLE_FIELDS)


class TestRoutes:
    @pytest.mark.parametrize('url', [
        'http://127.0.0.1:8787', 'http://localhost:8787/v1', 'https://[::1]:9000',
    ])
    def test_the_opus_route_is_loopback(self, url: str):
        route = OpusRouteConfig(base_url=url, api_key_env='OPUS_PLAN_KEY')

        assert route.base_url == url
        assert route.configured is True

    @pytest.mark.parametrize('url', [
        'https://api.anthropic.com', 'http://10.0.0.5:8787', 'ftp://127.0.0.1/x', '127.0.0.1:8787',
        'http://127.0.0.1.example.com',
    ])
    def test_a_non_loopback_opus_route_is_refused(self, url: str):
        with pytest.raises(ValidationError, match='base_url'):
            OpusRouteConfig(base_url=url, api_key_env='OPUS_PLAN_KEY')

    def test_an_opus_route_needs_both_an_endpoint_and_a_key(self):
        assert OpusRouteConfig(base_url='http://127.0.0.1:8787').configured is False
        assert OpusRouteConfig(api_key_env='OPUS_PLAN_KEY').configured is False

    def test_the_astra_route_takes_the_sdk_default_or_an_http_endpoint(self):
        """Which endpoint is allowed (only the plan proxy) is checked against plan_route by
        ``maintenance/triage_readers.py::build_routes``, which sees both sections."""
        assert AstraRouteConfig(api_key_env='OPENAI_API_KEY').base_url is None
        assert AstraRouteConfig(api_key_env='OPENAI_API_KEY').configured is True
        assert AstraRouteConfig(base_url='http://127.0.0.1:8090/v1', api_key_env='K').configured
        with pytest.raises(ValidationError, match='base_url'):
            AstraRouteConfig(base_url='not a url', api_key_env='OPENAI_API_KEY')

    @pytest.mark.parametrize('value', [
        'sk-ant-api03-abcdef', 'sk-proj-0123456789', 'opus key', '', '1KEY', 'lower_case',
    ])
    def test_a_key_field_holds_an_environment_variable_name_never_a_secret(self, value: str):
        with pytest.raises(ValidationError, match='api_key_env'):
            OpusRouteConfig(base_url='http://127.0.0.1:8787', api_key_env=value)
        with pytest.raises(ValidationError, match='api_key_env'):
            AstraRouteConfig(api_key_env=value)


class TestBounds:
    @pytest.mark.parametrize('field', [
        'daily_call_cap', 'pending_capacity', 'throttle_floor_seconds', 'latch_after_failures',
        'receipt_deadline_hours', 'call_timeout_seconds', 'run_deadline_seconds',
        'renderer_timeout_seconds', 'renderer_version', 'answer_fault_limit',
    ])
    @pytest.mark.parametrize('value', [0, -1])
    def test_a_non_positive_bound_is_refused_naming_its_field(self, field: str, value: int):
        with pytest.raises(ValidationError, match=field):
            TriageAuditConfig.model_validate({field: value})

    @pytest.mark.parametrize('value', [0, 2])
    def test_exactly_one_request_is_ever_in_flight(self, value: int):
        with pytest.raises(ValidationError, match='in_flight'):
            TriageAuditConfig(in_flight=value)

    def test_every_model_of_the_section_is_frozen(self):
        for model in (TriageAuditConfig, OpusRouteConfig, AstraRouteConfig):
            assert model.model_config.get('frozen') is True, model
