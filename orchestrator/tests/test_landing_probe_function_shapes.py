"""Which test functions a landing modified, read from a test file's old and new source text.

Drives orchestrator/src/orchestrator/landing_probe/function_shapes.py through its
public seam only. Inline source strings; no files, no spawns.
"""

from __future__ import annotations

import textwrap

import pytest

from orchestrator.landing_probe.function_shapes import (
    UnparsableTestSource,
    is_test_file,
    modified_test_functions,
)
from orchestrator.landing_probe.function_shapes import (
    test_function_qualnames as qualnames_of,  # aliased: pytest would collect the bare name
)


def _src(text: str) -> str:
    return textwrap.dedent(text)


_BASE = _src(
    '''
    import pytest


    def helper():
        return 1


    def test_value():
        """Checks the value."""
        assert helper() == 1, 'helper returns one'


    def test_other():
        assert True
    '''
)


class TestAnEditThatChangesWhatATestDoesIsAModification:
    def test_a_changed_assertion_value(self):
        new = _BASE.replace('helper() == 1,', 'helper() == 2,')
        assert modified_test_functions(_BASE, new) == ('test_value',)

    def test_a_changed_message_string(self):
        new = _BASE.replace("'helper returns one'", "'helper returns 1'")
        assert modified_test_functions(_BASE, new) == ('test_value',)

    def test_a_new_argument(self):
        new = _BASE.replace('def test_value():', 'def test_value(tmp_path):')
        assert modified_test_functions(_BASE, new) == ('test_value',)

    def test_a_removed_argument(self):
        old = _BASE.replace('def test_value():', 'def test_value(tmp_path):')
        assert modified_test_functions(old, _BASE) == ('test_value',)

    def test_an_added_decorator(self):
        new = _BASE.replace('def test_value():', '@pytest.mark.slow\ndef test_value():')
        assert modified_test_functions(_BASE, new) == ('test_value',)

    def test_a_changed_parametrize_list(self):
        old = _src(
            '''
            import pytest


            @pytest.mark.parametrize('n', [1, 2])
            def test_n(n):
                assert n
            '''
        )
        new = old.replace('[1, 2]', '[1, 2, 3]')
        assert modified_test_functions(old, new) == ('test_n',)

    def test_results_are_sorted_qualnames(self):
        new = _BASE.replace('helper() == 1,', 'helper() == 2,').replace('assert True', 'assert not False')
        assert modified_test_functions(_BASE, new) == ('test_other', 'test_value')


class TestAnEditThatLeavesTheCodeAloneIsNot:
    def test_a_docstring_only_edit(self):
        new = _BASE.replace('Checks the value.', 'Checks that the helper returns one.')
        assert modified_test_functions(_BASE, new) == ()

    def test_an_added_docstring(self):
        new = _BASE.replace('def test_other():\n', 'def test_other():\n    """Always true."""\n')
        assert modified_test_functions(_BASE, new) == ()

    def test_a_comment_only_edit(self):
        new = _BASE.replace('    assert True\n', '    # trivially true\n    assert True  # yes\n')
        assert modified_test_functions(_BASE, new) == ()

    def test_a_reformat(self):
        new = _BASE.replace(
            "assert helper() == 1, 'helper returns one'",
            "assert (\n        helper()   ==   1\n    ), (\n        'helper returns one'\n    )",
        )
        assert modified_test_functions(_BASE, new) == ()

    def test_moving_a_function_within_the_file(self):
        new = _src(
            '''
            import pytest


            def test_other():
                assert True


            def helper():
                return 1


            def test_value():
                """Checks the value."""
                assert helper() == 1, 'helper returns one'
            '''
        )
        assert modified_test_functions(_BASE, new) == ()

    def test_an_added_function(self):
        new = _BASE + '\n\ndef test_added():\n    assert False\n'
        assert modified_test_functions(_BASE, new) == ()

    def test_a_deleted_function(self):
        old = _BASE + '\n\ndef test_deleted():\n    assert False\n'
        assert modified_test_functions(old, _BASE) == ()

    def test_a_helper_function_edit(self):
        new = _BASE.replace('return 1', 'return 2')
        assert modified_test_functions(_BASE, new) == ()


_COLLECTION = _src(
    '''
    import pytest


    def test_module_level():
        pass


    async def test_async():
        pass


    def helper_test():
        pass


    def not_a_test():
        pass


    class TestOuter:
        def test_method(self):
            pass

        async def test_async_method(self):
            pass

        def helper(self):
            pass

        class TestInner:
            def test_deep(self):
                pass

        class Helper:
            def test_hidden(self):
                pass


    class Plain:
        def test_not_collected(self):
            pass


    class TestWithInit:
        def __init__(self):
            pass

        def test_not_collected(self):
            pass
    '''
)


class TestQualnamesFollowPytestsDefaultCollection:
    def test_the_collected_names(self):
        assert qualnames_of(_COLLECTION) == frozenset(
            {
                'test_module_level',
                'test_async',
                'TestOuter::test_method',
                'TestOuter::test_async_method',
                'TestOuter::TestInner::test_deep',
            }
        )

    def test_a_nested_method_edit_is_named_by_its_full_qualname(self):
        new = _COLLECTION.replace(
            'def test_deep(self):\n            pass', 'def test_deep(self):\n            assert 1'
        )
        assert new != _COLLECTION
        assert modified_test_functions(_COLLECTION, new) == ('TestOuter::TestInner::test_deep',)

    def test_an_edit_inside_an_uncollected_class_is_not_a_modification(self):
        new = _COLLECTION.replace(
            'class Plain:\n    def test_not_collected(self):\n        pass',
            'class Plain:\n    def test_not_collected(self):\n        assert 0',
        )
        assert new != _COLLECTION
        assert modified_test_functions(_COLLECTION, new) == ()


class TestARedefinedName:
    def test_the_later_definition_is_the_one_compared(self):
        old = _src(
            '''
            def test_twice():
                assert 1


            def test_twice():
                assert 2
            '''
        )
        first_edited = old.replace('assert 1', 'assert 3')
        second_edited = old.replace('assert 2', 'assert 3')
        assert modified_test_functions(old, first_edited) == ()
        assert modified_test_functions(old, second_edited) == ('test_twice',)


class TestUnparsableSource:
    def test_raises_a_typed_error_naming_the_line(self):
        broken = 'def test_ok():\n    pass\n\n\ndef test_broken(:\n    pass\n'
        with pytest.raises(UnparsableTestSource, match='line 5'):
            modified_test_functions(_BASE, broken)

    def test_either_side_can_be_the_broken_one(self):
        with pytest.raises(UnparsableTestSource):
            qualnames_of('def test_x(:\n')


class TestIsTestFile:
    @pytest.mark.parametrize(
        'path',
        ['test_x.py', 'tests/test_x.py', 'pkg/tests/x_test.py', 'a/b/test_.py'],
    )
    def test_pytests_default_python_files(self, path):
        assert is_test_file(path)

    @pytest.mark.parametrize(
        'path',
        ['x.py', 'tests/conftest.py', 'tests/_helpers.py', 'tests/test_x.txt', 'test_dir/x.py', 'testx.py'],
    )
    def test_anything_else(self, path):
        assert not is_test_file(path)
