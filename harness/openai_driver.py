"""Drive a GPT model through the OpenAI Agents SDK with the same tools, prompt and limits as the Claude arms.

The tool implementations are the harness's own (the SdkMcpTool handlers built in harness.run.one_run); this module only
wraps them as OpenAI function tools, so both SDKs call identical code. Cost is computed from token counts at OpenAI's
standard short-context list price (developers.openai.com/api/docs/pricing, checked 2 Dec 2026). The usage data does not
separate cache writes from plain input, so all uncached input is charged at the cache-write price: a tight upper bound,
used both for the per-run budget and in the record.
"""

from __future__ import annotations

from agents import Agent, ModelSettings, RunHooks, Runner, function_tool, set_tracing_disabled
from agents.exceptions import MaxTurnsExceeded
from openai.types.shared import Reasoning

set_tracing_disabled(True)  # keep runs local

# $ per million tokens: uncached input (charged at the 30-minute cache-write price), cached input, output
PRICES = {"gpt-6.2-sol": (2.50, 0.10, 10.0)}


def price(model: str, uncached: int, cached: int, output: int) -> float:
    pin, pcache, pout = PRICES[model]
    return round((uncached * pin + cached * pcache + output * pout) / 1e6, 4)


class BudgetExceeded(Exception):
    pass


def _text(result: dict) -> str:
    return "\n".join(c.get("text", "") for c in result.get("content", []))


def wrap_tools(tools: list, tlog) -> list:
    """SdkMcpTool -> OpenAI function tools with the same names, descriptions and arguments."""
    by = {t.name: t for t in tools}
    out = []

    async def call(name: str, args: dict) -> str:
        tlog("tool_use", {"name": name, "input": {k: (v if len(str(v)) < 4000 else str(v)[:4000] + "...") for k, v in args.items()}})
        text = _text(await by[name].handler(args))
        tlog("tool_result", text[:6000])
        return text

    if "sh" in by:
        @function_tool(name_override="sh", description_override=by["sh"].description)
        async def sh(command: str) -> str:
            return await call("sh", {"command": command})
        out.append(sh)
    if "read_file" in by:
        @function_tool(name_override="read_file", description_override=by["read_file"].description)
        async def read_file(path: str, offset: int | None = None, limit: int | None = None) -> str:
            return await call("read_file", {"path": path, "offset": offset, "limit": limit})
        out.append(read_file)
    if "write_file" in by:
        @function_tool(name_override="write_file", description_override=by["write_file"].description)
        async def write_file(path: str, content: str) -> str:
            return await call("write_file", {"path": path, "content": content})
        out.append(write_file)
    if "edit_file" in by:
        @function_tool(name_override="edit_file", description_override=by["edit_file"].description)
        async def edit_file(path: str, old_text: str, new_text: str) -> str:
            return await call("edit_file", {"path": path, "old_text": old_text, "new_text": new_text})
        out.append(edit_file)
    if "run_oracle" in by:
        @function_tool(name_override="run_oracle", description_override=by["run_oracle"].description)
        async def run_oracle() -> str:
            return await call("run_oracle", {})
        out.append(run_oracle)
    if "run_load" in by:
        @function_tool(name_override="run_load", description_override=by["run_load"].description)
        async def run_load() -> str:
            return await call("run_load", {})
        out.append(run_load)
    assert len(out) == len(tools), f"unwrapped tools: {set(by) - {t.name for t in out}}"
    return out


async def drive(model: str, system: str, prompt: str, tools: list, limits: dict, tlog, agent: dict) -> str:
    """Runs the agent; fills `agent` (the run record's agent dict) in place; returns the final text."""
    acc = {"calls": 0, "input": 0, "cached": 0, "output": 0, "reasoning": 0}
    last_text = [""]

    def cost() -> float:
        return price(model, acc["input"] - acc["cached"], acc["cached"], acc["output"])

    class Hooks(RunHooks):
        async def on_llm_end(self, context, agent_, response) -> None:
            u = response.usage
            acc["calls"] += 1
            acc["input"] += u.input_tokens or 0
            acc["output"] += u.output_tokens or 0
            acc["cached"] += getattr(getattr(u, "input_tokens_details", None), "cached_tokens", 0) or 0
            acc["reasoning"] += getattr(getattr(u, "output_tokens_details", None), "reasoning_tokens", 0) or 0
            for item in response.output:
                for c in getattr(item, "content", None) or []:
                    t = getattr(c, "text", None)
                    if t:
                        tlog("text", t)
                        last_text[0] = t
            if cost() > limits["max_usd"]:
                raise BudgetExceeded(f"${cost()} > ${limits['max_usd']}")

    oa = Agent(name="porter", instructions=system, tools=wrap_tools(tools, tlog), model=model,
               model_settings=ModelSettings(reasoning=Reasoning(effort="medium")))
    final = ""
    try:
        res = await Runner.run(oa, prompt, max_turns=limits["max_turns"], hooks=Hooks())
        final = str(res.final_output or "")
    except MaxTurnsExceeded:
        agent["stopped_by"] = "max_turns"
    except BudgetExceeded:
        agent["stopped_by"] = "budget"
    finally:
        agent.update(cost_usd=cost(), cost_basis="list price; uncached input at cache-write price (upper bound)",
                     turns=acc["calls"], input_tokens=acc["input"] - acc["cached"], cache_read_tokens=acc["cached"],
                     output_tokens=acc["output"], reasoning_tokens=acc["reasoning"], cache_write_tokens=0)
    return final or last_text[0]
