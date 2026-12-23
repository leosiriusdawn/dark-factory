"""QualifiedTaskRef: a config-layer task id that always carries its project (task 5541)."""

from __future__ import annotations

import json

import pytest
from pydantic import ValidationError

from fused_memory.config.qualified_task_ref import QualifiedTaskRef


class TestQualifiedTaskRef:
    def test_qualified_id_is_the_project_colon_number_form(self) -> None:
        assert QualifiedTaskRef(project_id='dark_factory', task_id=3011).qualified_id == 'dark_factory:3011'

    def test_frozen(self) -> None:
        ref = QualifiedTaskRef(project_id='dark_factory', task_id=3011)
        with pytest.raises(ValidationError):
            ref.task_id = 1

    def test_unknown_key_rejected(self) -> None:
        with pytest.raises(ValidationError):
            QualifiedTaskRef.model_validate({'project_id': 'dark_factory', 'task_id': 3011, 'note': 'x'})

    def test_non_canonical_project_id_names_value_and_canonical_form(self) -> None:
        with pytest.raises(ValidationError) as excinfo:
            QualifiedTaskRef(project_id='dark-factory', task_id=3011)
        message = str(excinfo.value)
        assert 'dark-factory' in message
        assert 'dark_factory' in message

    @pytest.mark.parametrize('project_id', ['/home/leo/src/dark-factory', '', 'dark factory'])
    def test_path_shaped_empty_or_unsafe_project_id_rejected(self, project_id: str) -> None:
        with pytest.raises(ValidationError):
            QualifiedTaskRef(project_id=project_id, task_id=3011)

    @pytest.mark.parametrize('task_id', [0, -1, True, '3011'])
    def test_task_id_must_be_a_strict_positive_int(self, task_id: object) -> None:
        with pytest.raises(ValidationError):
            QualifiedTaskRef.model_validate({'project_id': 'dark_factory', 'task_id': task_id})

    def test_dict_shape_validates(self) -> None:
        ref = QualifiedTaskRef.model_validate({'project_id': 'reify', 'task_id': 7244})
        assert ref.qualified_id == 'reify:7244'

    def test_json_round_trip(self) -> None:
        ref = QualifiedTaskRef(project_id='dark_factory', task_id=3011)
        assert QualifiedTaskRef.model_validate(json.loads(json.dumps(ref.model_dump(mode='json')))) == ref
