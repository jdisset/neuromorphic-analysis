from typing import Annotated, TypeVar

from dracon import RawExpression
from dracon.interpolation import evaluate_expression
from pydantic import BaseModel, ConfigDict, WrapValidator


class Model(BaseModel):
    """Authoring-facing base: an unknown key is a typo, never silently dropped."""

    model_config = ConfigDict(extra="forbid")


def _keep_raw(v: object, handler):
    return v if isinstance(v, RawExpression) else handler(v)


# a string broodmon evaluates at runtime iff it was authored `!raw "..."`
# (a dracon RawExpression); a plain string is verbatim, `${...}` and all
Runtime = Annotated[str, WrapValidator(_keep_raw)]


def expression(text: str, ctx: dict, *, permissive: bool = False) -> object:
    """Evaluate one `${...}` template against runtime state; the one evaluator."""
    return evaluate_expression(
        text, context=ctx, permissive=permissive, enable_shorthand_vars=False
    )


T = TypeVar("T")


def evaluate(value: T, ctx: dict) -> T:
    """Resolve the runtime expressions in `value`, recursing into containers
    and models; anything without a RawExpression comes back as the same object."""
    if isinstance(value, RawExpression):
        out = expression(value, ctx, permissive=True)
        return out if isinstance(out, str) else str(out)  # type: ignore[return-value]
    if isinstance(value, dict):
        new = {k: evaluate(v, ctx) for k, v in value.items()}
        return value if all(new[k] is v for k, v in value.items()) else new  # type: ignore[return-value]
    if isinstance(value, list):
        items = [evaluate(v, ctx) for v in value]
        return value if all(a is b for a, b in zip(items, value)) else items  # type: ignore[return-value]
    if isinstance(value, BaseModel):
        fields = {k: getattr(value, k) for k in type(value).model_fields}
        new = {k: n for k, v in fields.items() if (n := evaluate(v, ctx)) is not v}
        return value.model_copy(update=new) if new else value
    return value
