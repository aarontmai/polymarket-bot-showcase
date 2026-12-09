"""Shared base for the components extracted from bot.py in the
Release 1 monolith split (budget.py, reconcile.py, exits.py,
learning.py).

A HostComponent holds exactly one explicit dependency: the host
Bot instance, supplied at construction. Method bodies moved out
of Bot operate on the host's state exactly as they did when they
were Bot methods: attribute reads/writes that are not the
component's own are delegated to the host, so each component is
a stateless behavior unit and Bot remains the single owner of
all state. bot.py imports the components; the components never
import bot.py (the host is referenced structurally, never by
module).
"""


class HostComponent:
    """Stateless behavior unit delegating state access to a host."""

    _OWN_ATTRS = frozenset({"_host"})

    def __init__(self, host):
        object.__setattr__(self, "_host", host)

    def __getattr__(self, name):
        # Only called when normal lookup (class, then instance
        # dict) fails -- i.e. for host-owned attributes.
        try:
            host = object.__getattribute__(self, "_host")
        except AttributeError:
            raise AttributeError(name)
        return getattr(host, name)

    def __setattr__(self, name, value):
        if name in type(self)._OWN_ATTRS:
            object.__setattr__(self, name, value)
        else:
            setattr(object.__getattribute__(self, "_host"),
                    name, value)
