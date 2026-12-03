# -*- coding: utf-8 -*-
"""Shared npipe:// URI acceptance table (T-NP-01): agent and gateway parsers must agree on every case."""

NPIPE_URI_ACCEPT = (
    ("npipe://./pipe/qgw", "qgw"),
    ("NPIPE://./pipe/QGW-1.a_b", "QGW-1.a_b"),
    ("npipe://./pipe/0", "0"),
    ("npipe://./pipe/" + "a" * 80, "a" * 80),
)

NPIPE_URI_REJECT = (
    "npipe://host/pipe/x",
    "npipe://localhost/pipe/x",
    "npipe://127.0.0.1/pipe/x",
    "npipe:////./pipe/x",
    "npipe://./pipe/a/b",
    "npipe://./pipe/..\\x",
    "npipe://.\\pipe\\x",
    "npipe://./pipe/a%2fb",
    "npipe://./pipe/x?y=1",
    "npipe://./pipe/x#frag",
    "npipe://./pipe/x;p",
    "npipe://u@./pipe/x",
    "npipe://u:p@./pipe/x",
    "npipe://.:1234/pipe/x",
    "npipe://./x/qgw",
    "npipe://./pipe/",
    "npipe://./pipe",
    "npipe://./pipe/" + "a" * 81,
    "npipe://./pipe/.hidden",
    "npipe://./pipe/-x",
    "npipe://./pipe/_x",
    "npipe://./pipe/q gw",
    "npipe://./pipe/qgw\n",
    "npipe://./pipe/q\tgw",
    "npipe://./PIPE/qgw",
    "npipe://./pipe/GLOBALROOT\\Device\\x",
)
