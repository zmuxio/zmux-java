#!/usr/bin/env python3
"""Flag platform API references in a dex file that need a newer Android API level.

Usage: android-api-check.py [--jvm-only <class-prefix>]... [--allow <class-prefix>=<api>]... <api-versions.xml> <min-api> <classes.dex|dexdump.txt> [...]

The dex is the D8 output (after desugaring and backports), so what is left is
exactly what the device must provide. Every class, method and field reference
whose owner is a platform class (java/, javax/, android/, dalvik/, org/json/,
org/w3c/, org/xml/, sun/) is resolved through the class hierarchy in
api-versions.xml; a reference that is missing or whose `since` exceeds
min-api is reported. References made from classes under a --jvm-only
prefix are skipped: those classes are loaded only on a JVM. Classes under an --allow prefix may use APIs up to
the given level: they guard the call themselves. Exit status 1 when anything is reported.
"""
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET

PLATFORM = ("java/", "javax/", "android/", "dalvik/", "org/json/", "org/w3c/", "org/xml/", "sun/")
REF = re.compile(r"(L[\w/$]+;)\.([\w<>$]+):([^\s,]+)")
TYPE = re.compile(r"L([\w/$]+);")
# Members inherited from the non-public AbstractStringBuilder (setLength, for one) are absent from api-versions.xml,
# which lists only the members these classes declare; that superclass has been there since API 1. Members added
# later (isEmpty, API 35) are declared on the classes themselves and are still checked.
HIDDEN_SUPER = {"java/lang/StringBuilder", "java/lang/StringBuffer"}
CLASS = re.compile(r"\s*Class descriptor\s*:\s*'L([\w/$]+);'")


def version(text, default):
    if text is None:
        return default
    return float(text)


def load_api(path):
    classes = {}
    for cls in ET.parse(path).getroot().iter("class"):
        since = version(cls.get("since"), 1.0)
        removed = cls.get("removed")
        members = {}
        for kind in ("method", "field"):
            for m in cls.iter(kind):
                members[m.get("name")] = (version(m.get("since"), since), m.get("removed"))
        supers = [e.get("name") for e in cls.iter("extends")] + [e.get("name") for e in cls.iter("implements")]
        classes[cls.get("name")] = (since, removed, members, supers)
    return classes


def dexdump_text(path):
    if path.endswith(".txt"):
        with open(path, encoding="utf-8") as f:
            return f.read()
    sdk = os.environ.get("ANDROID_HOME") or os.path.expanduser("~/Library/Android/sdk")
    tool = os.environ.get("DEXDUMP")
    if not tool:
        tools = sorted(os.listdir(os.path.join(sdk, "build-tools")))
        tool = os.path.join(sdk, "build-tools", tools[-1], "dexdump")
    return subprocess.run([tool, "-d", path], check=True, capture_output=True, text=True, errors="replace").stdout


def lookup(classes, owner, name, seen=None):
    """Return the (since, removed) of the member visible on owner, searching supertypes."""
    seen = seen if seen is not None else set()
    if owner in seen or owner not in classes:
        return None
    seen.add(owner)
    since, _, members, supers = classes[owner]
    if name in members:
        return members[name]
    for s in supers:
        found = lookup(classes, s, name, seen)
        if found is not None:
            return found
    return None


def check(classes, min_api, owner_desc, name, sig):
    owner = owner_desc[1:-1]
    if not owner.startswith(PLATFORM):
        return None
    if owner not in classes:
        return f"missing class {owner}"
    if sig is None:
        since = classes[owner][0]
        return f"API {since:g} class {owner}" if since > min_api else None
    member = name + sig if "(" in sig else name
    found = lookup(classes, owner, member)
    if found is None and owner in HIDDEN_SUPER:
        return None
    if found is None:
        return f"missing {owner}.{member}"
    if found[1] is not None and float(found[1]) <= min_api:
        return f"removed {owner}.{member} (API {found[1]})"
    if found[0] > min_api:
        return f"API {found[0]:g} {owner}.{member}"
    return None


def main():
    args = sys.argv[1:]
    skip = []
    allow = []
    while args and args[0] in ("--jvm-only", "--allow"):
        if args[0] == "--jvm-only":
            skip.append(args[1].replace(".", "/"))
        else:
            prefix, level = args[1].rsplit("=", 1)
            allow.append((prefix.replace(".", "/"), float(level)))
        args = args[2:]
    if len(args) < 3:
        print(__doc__)
        return 2
    classes = load_api(args[0])
    min_api = float(args[1])
    problems = {}
    for path in args[2:]:
        current = ""
        for line in dexdump_text(path).splitlines():
            header = CLASS.match(line)
            if header:
                current = header.group(1)
                continue
            if any(current.startswith(s) for s in skip):
                continue
            level = max([lv for p, lv in allow if current.startswith(p)] + [min_api])
            found = [check(classes, level, o, n, g) for o, n, g in REF.findall(line)]
            refs = {m for m in REF.findall(line)}
            for t in TYPE.findall(line):
                if not any(o == "L" + t + ";" for o, _, _ in refs):
                    found.append(check(classes, level, "L" + t + ";", None, None))
            for f in found:
                if f is not None:
                    problems.setdefault(f, set()).add(current)
    for p in sorted(problems):
        users = sorted(problems[p])
        print(f"{p}  <- {', '.join(users[:4])}{' ...' if len(users) > 4 else ''}")
    print(f"android-api-check: {len(problems)} problem(s) above min-api {min_api:g}", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
