"""What ``env:`` sets (task 10.8): which of a script's variables and expressions are filled in, and
the bound on what they grow to."""

from __future__ import annotations

import time

import pytest
import yaml

from lineagepilot_core.parsers import safe_yaml
from lineagepilot_core.readers.common.yaml_values import from_yaml
from lineagepilot_core.readers.github_actions import environment
from lineagepilot_core.readers.github_actions.environment import (
    Environment,
    TooLong,
    names_set,
    unclosed,
)


def env(*layers: dict) -> Environment:
    found = Environment()
    for layer in layers:
        node = safe_yaml.compose(yaml.safe_dump(layer).encode(), 1000, core=True)
        found = found.within(from_yaml(node, "x.yml"))
    return found


class TestScript:
    @pytest.mark.parametrize(
        ("script", "filled"),
        [
            ("dbt run -s $A", "dbt run -s one"),
            ("dbt run -s ${A}", "dbt run -s one"),
            ('dbt run -s "$A"', 'dbt run -s "one"'),
            ("dbt run -s ${{ env.A }}", "dbt run -s one"),
            ("dbt run -s ${{env['A']}}", "dbt run -s one"),
            ("dbt run -s '$A'", "dbt run -s '$A'"),
            ("dbt run -s '${{ env.A }}'", "dbt run -s 'one'"),  # GitHub fills it in first
            (r"dbt run -s \$A", r"dbt run -s \$A"),
            ("dbt run -s $AB ${A}B $A-B", "dbt run -s $AB oneB one-B"),
            ("dbt run -s ${A:-two}", "dbt run -s ${A:-two}"),
            ("dbt run -s ${{ vars.A }}", "dbt run -s ${{ vars.A }}"),
            ("dbt run -s ${{ env.A || 'x' }}", "dbt run -s ${{ env.A || 'x' }}"),
            ("A=two; dbt run -s $A", "A=two; dbt run -s $A"),
            ("for A in x y; do dbt run -s $A; done", "for A in x y; do dbt run -s $A; done"),
            ("dbt run -s $N $T $E", "dbt run -s 3 true "),
            ("dbt run -s $SYNTAX", "dbt run -s $SYNTAX"),
            ("dbt run -s $OPEN", "dbt run -s $OPEN"),
            ("dbt run -s $LIST", "dbt run -s $LIST"),
            ("no variable", "no variable"),
        ],
    )
    def test_what_is_filled_in(self, script, filled):
        found = env(
            {"A": "one", "N": 3, "T": True, "E": None, "LIST": [1], "SYNTAX": "a; b", "OPEN": "${{"}
        )
        assert found.script(script) == filled

    def test_a_value_sees_what_is_set_outside_its_own_env(self):
        found = env({"A": "one"}, {"A": "${{ env.A }} two", "B": "${{ env.A }}"})
        assert (found.get("A"), found.get("B")) == ("one two", "one")

    def test_a_value_that_names_itself_is_not_followed(self):
        assert env({"A": "${{ env.A }}"}).script("$A") == "${{ env.A }}"

    def test_names_no_longer_known(self):
        found = env({"A": "one", "B": "two"})
        assert found.without(["A"]).script("$A $B") == "$A two"
        assert found.without([]) is found

    def test_the_values_the_shell_parser_is_given(self):
        """Each as a string, with ``${{ env.X }}`` filled in; not a secret, nor syntax (LP-ur9p)."""
        found = env(
            {"A": "one", "N": 3, "T": True, "E": None, "LIST": [1], "SYNTAX": "a; b"},
            {"B": "${{ env.A }} two", "S": "${{ secrets.X }}", "OPEN": "${{"},
        )
        assert found.literals() == {"A": "one", "B": "one two", "E": "", "N": "3", "T": "true"}
        assert "A" not in found.without(["A"]).literals()

    def test_no_env_adds_no_layer(self):
        found = Environment()
        assert found.within(None) is found and found.script("$A") == "$A"


class TestBounds:
    def test_values_that_grow_are_stopped(self):
        """Each names the one outside it ten times: the tenth would be 10**11 characters."""
        layers = [{"A": "x" * 10}] + [{"A": "${{ env.A }}" * 10}] * 10
        start = time.perf_counter()
        with pytest.raises(TooLong):
            env(*layers).script("$A")
        assert time.perf_counter() - start < 5

    def test_a_long_script_is_not_read(self):
        with pytest.raises(TooLong):
            Environment().script("x" * (environment.MAX_TEXT + 1))

    def test_many_quotes_and_expressions_take_linear_time(self):
        text = ("'$A' \"$A\" ${{ env.A }} ${{ x " * 9000)[: environment.MAX_TEXT - 1]
        start = time.perf_counter()
        with pytest.raises(TooLong):
            env({"A": "y" * 60}).script(text)
        assert time.perf_counter() - start < 5


@pytest.mark.parametrize(
    ("text", "found"),
    [("", False), ("${{ a }}", False), ("${{ a", True), ("${{ a }} ${{", True), ("}} x", False)],
)
def test_an_expression_that_is_never_closed(text, found):
    assert unclosed(text) is found


def test_the_names_a_script_sets():
    script = 'A=1 B+=2; for C in x; do read -r D; done; echo "E=1" >> $GITHUB_ENV; --f=1; $G=2'
    assert names_set(script) == {"A", "B", "C", "D", "E"}
