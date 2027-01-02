# Composition in std

Build higher-level operations out of the same lower-level operations that applications use. Start with the smallest step that owns a decision. Give it a name when another pipeline can reuse it.

The [config export](tests/tool_files.py) composes a schedule, a lock, a typed read and a writer. The [lock implementation](src/std/files.py) uses a [capability](src/std/capabilities.py) to hold and release the descriptor. The platform supplies the file operations. An improvement to the capability reaches every lock that uses it.

Use `>>` for data flow. Let callers supply the source and destination. Grouping steps or naming a pipeline must preserve the order of work, its failures, its resource lifetimes and the services it needs. A step and a longer pipeline both take input through `>>`.

Make a scope visible when it changes which work can run again or how long a resource lives. Parentheses configure the operation, brackets select its policy or resource, and the final call supplies the body. Omit the configuration call when there is nothing to configure.

std’s values cannot change, so a collection, result, effect or record of a narrower type is accepted wherever one of a wider type is expected. A mapping’s key type is the exception, because a lookup takes a key. Write the class as `class Name[T]` and shape its methods so that the type checker infers this. Do not declare a type variable to force it.

Replace a superseded API in place. Remove the old spelling and update std’s own callers and examples together. Adopters move to the endorsed API when they upgrade. We maintain no compatibility aliases or backport branches.

Build from primitives. A primitive does one thing to the outside world or one pure translation, and takes as few arguments as it can. Everything else std offers is a named pipeline of primitives, and it is written that way in std's own source. When a convenience cannot be written as a pipeline, add the missing primitive; do not add arguments to an existing one. Projects use the conveniences and compose their own in the same way.

When proposing a public operation, show a real caller and try composing the existing API first. State the guarantee std supplies and the choice the caller keeps. If composition falls short, show where it fails and test the smallest change that fixes it.

When we adopt a pattern, check the guidance adopters get from [Standards](https://github.com/orchestra-dev/standards). File any missing or conflicting rule with an example to flag, the working std replacement and a similar case the check should leave alone.
