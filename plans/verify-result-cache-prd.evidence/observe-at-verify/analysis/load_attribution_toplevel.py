"""SCRATCH (observe pilot, Part 2 sensitivity): load_attribution.py with the import closure
restricted to imports that run at load: function bodies and `if TYPE_CHECKING:` blocks are
cut from every source before closure.py reads it. Writes load_attribution_toplevel.json."""
import ast
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import load_attribution as la


class Cut(ast.NodeTransformer):
    def visit_FunctionDef(self, node):
        node.body = [ast.Pass()]
        return node

    visit_AsyncFunctionDef = visit_FunctionDef

    def visit_If(self, node):
        test = node.test
        name = test.id if isinstance(test, ast.Name) else test.attr if isinstance(test, ast.Attribute) else None
        if name == 'TYPE_CHECKING':
            node.body = [ast.Pass()]
        self.generic_visit(node)
        return node


def cut(source):
    try:
        tree = ast.parse(source)
    except (SyntaxError, ValueError):
        return source
    return ast.unparse(ast.fix_missing_locations(Cut().visit(tree)))


la.SOURCES = {path: cut(text) for path, text in la.SOURCES.items()}
la.OUT_NAME = 'load_attribution_toplevel.json'
la.main()
