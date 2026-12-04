"""Insert checkpoints into the statement blocks of an async function."""

import __future__
import ast
import inspect
from types import CodeType, FunctionType
from uuid import uuid4


class _Checkpoints(ast.NodeTransformer):
    def __init__(self, checkpoint_name, sleep_resolver_name, nested_wrapper_name):
        self.checkpoint_name = checkpoint_name
        self.sleep_resolver_name = sleep_resolver_name
        self.nested_wrapper_name = nested_wrapper_name

    def visit_AsyncFunctionDef(self, node):
        if self.is_async_generator(node):
            return node
        self.instrument_body(node)
        node.decorator_list.append(
            ast.copy_location(ast.Name(self.nested_wrapper_name, ast.Load()), node)
        )
        return node

    @staticmethod
    def is_async_generator(node):
        pending = list(node.body)
        while pending:
            child = pending.pop()
            if isinstance(child, (ast.Yield, ast.YieldFrom)):
                return True
            if not isinstance(
                child, (ast.AsyncFunctionDef, ast.FunctionDef, ast.ClassDef, ast.Lambda)
            ):
                pending.extend(ast.iter_child_nodes(child))
        return False

    def visit_FunctionDef(self, node):
        return node

    visit_ClassDef = visit_FunctionDef

    def instrument_body(self, function):
        docstring_length = int(ast.get_docstring(function) is not None)
        statements = function.body[docstring_length:] or [
            ast.copy_location(ast.Pass(), function)
        ]
        function.body[docstring_length:] = self.visit_block(statements)

    def visit_Call(self, node):
        self.generic_visit(node)
        target = node.func
        if isinstance(target, ast.Name) or (
            isinstance(target, ast.Attribute)
            and target.attr in {"sleep", "sleep_forever"}
        ):
            node.func = ast.copy_location(
                ast.Call(ast.Name(self.sleep_resolver_name, ast.Load()), [target], []),
                target,
            )
        return node

    def visit_block(self, statements):
        result = []
        for statement in statements:
            checkpoint = ast.Expr(
                ast.Await(ast.Call(ast.Name(self.checkpoint_name, ast.Load()), [], []))
            )
            result.extend((ast.copy_location(checkpoint, statement), self.visit(statement)))
        return result

    def generic_visit(self, node):
        for field, value in ast.iter_fields(node):
            if isinstance(value, list) and value and isinstance(value[0], ast.stmt):
                setattr(node, field, self.visit_block(value))
            elif isinstance(value, list):
                for child in value:
                    if isinstance(child, ast.AST):
                        self.visit(child)
            elif isinstance(value, ast.AST):
                self.visit(value)
        return node


def instrument(func, checkpoint, resolve_sleep, wrap_nested):
    try:
        lines, _ = inspect.findsource(func.__code__)
    except (OSError, TypeError) as error:
        raise TypeError("@pausable requires retrievable Python source") from error

    filename = func.__code__.co_filename
    flags = 0
    for name in __future__.all_feature_names:
        flags |= getattr(__future__, name).compiler_flag
    flags &= func.__code__.co_flags
    tree = compile(
        "".join(lines),
        filename,
        "exec",
        flags | ast.PyCF_ONLY_AST,
        dont_inherit=True,
    )
    function = next(
        (
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.AsyncFunctionDef)
            and node.name == func.__code__.co_name
            and (node.decorator_list or [node])[0].lineno == func.__code__.co_firstlineno
        ),
        None,
    )
    if function is None:
        raise TypeError("@pausable could not locate the async function's source")

    function.decorator_list = []
    function.args = ast.arguments(
        posonlyargs=[ast.arg(arg.arg) for arg in function.args.posonlyargs],
        args=[ast.arg(arg.arg) for arg in function.args.args],
        vararg=ast.arg(function.args.vararg.arg) if function.args.vararg else None,
        kwonlyargs=[ast.arg(arg.arg) for arg in function.args.kwonlyargs],
        kw_defaults=[None] * len(function.args.kwonlyargs),
        kwarg=ast.arg(function.args.kwarg.arg) if function.args.kwarg else None,
        defaults=[],
    )
    function.returns = None
    function.type_comment = None
    if hasattr(function, "type_params"):
        function.type_params = []

    checkpoint_name = f"_pausio_checkpoint_{uuid4().hex}"
    sleep_resolver_name = f"_pausio_sleep_{uuid4().hex}"
    nested_wrapper_name = f"_pausio_nested_{uuid4().hex}"
    transformer = _Checkpoints(checkpoint_name, sleep_resolver_name, nested_wrapper_name)
    transformer.instrument_body(function)

    # Compile in a synthetic lexical scope, then bind the original cells.
    # The checkpoint gets its own cell, so module globals need no changes.
    cells = dict(zip(func.__code__.co_freevars, func.__closure__ or ()))
    cells[checkpoint_name] = (lambda: checkpoint).__closure__[0]
    cells[sleep_resolver_name] = (lambda: resolve_sleep).__closure__[0]
    cells[nested_wrapper_name] = (lambda: wrap_nested).__closure__[0]
    outer = ast.parse("def _pausio_scope(): pass").body[0]
    outer.args.args = [ast.arg(name) for name in cells]
    parent = func.__qualname__.split(".")[:-1]
    class_name = next(
        (
            name for index, name in reversed(list(enumerate(parent)))
            if name != "<locals>"
            and (index + 1 == len(parent) or parent[index + 1] != "<locals>")
        ),
        None,
    )
    if class_name is None:
        outer.body = [function]
    else:
        class_scope = ast.parse(f"class {class_name}: pass").body[0]
        class_scope.body = [function]
        outer.body = [class_scope]
    module = ast.fix_missing_locations(ast.Module(body=[outer], type_ignores=[]))
    compiled = compile(module, filename, "exec", flags, dont_inherit=True)
    scope_code = next(const for const in compiled.co_consts if isinstance(const, CodeType))
    if class_name is not None:
        scope_code = next(
            const for const in scope_code.co_consts if isinstance(const, CodeType)
        )
    code = next(
        const for const in scope_code.co_consts if isinstance(const, CodeType)
    )
    if hasattr(code, "co_qualname"):
        code = code.replace(co_qualname=func.__qualname__)
    transformed = FunctionType(
        code, func.__globals__, func.__name__, func.__defaults__,
        tuple(cells[name] for name in code.co_freevars),
    )
    transformed.__kwdefaults__ = func.__kwdefaults__
    return transformed


class _ModuleFunctions(ast.NodeVisitor):
    def __init__(self, transformer):
        self.transformer = transformer

    def visit_AsyncFunctionDef(self, node):
        if not any(
            isinstance(decorator, ast.Name)
            and decorator.id == self.transformer.nested_wrapper_name
            for decorator in node.decorator_list
        ):
            self.transformer.visit_AsyncFunctionDef(node)
        self.generic_visit(node)


def instrument_module(source: bytes, filename: str) -> CodeType:
    tree = ast.parse(source, filename)
    suffix = uuid4().hex
    helpers = {
        "_statement_checkpoint": f"_pausio_checkpoint_{suffix}",
        "_resolve_sleep": f"_pausio_sleep_{suffix}",
        "_wrap_nested": f"_pausio_wrap_{suffix}",
    }
    _ModuleFunctions(_Checkpoints(*helpers.values())).visit(tree)

    # Keep the module docstring and future imports in their original positions.
    index = int(ast.get_docstring(tree) is not None)
    while index < len(tree.body):
        statement = tree.body[index]
        if not isinstance(statement, ast.ImportFrom) or statement.module != "__future__":
            break
        index += 1
    tree.body.insert(
        index,
        ast.ImportFrom("pausio", [ast.alias(name, alias) for name, alias in helpers.items()], 0),
    )
    return compile(ast.fix_missing_locations(tree), filename, "exec", dont_inherit=True)
