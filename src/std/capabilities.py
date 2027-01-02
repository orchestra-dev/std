from contextlib import ExitStack, contextmanager
from dataclasses import replace
from functools import partial
from typing import Final, Never, Self, cast, final, overload
lazy from collections.abc import Callable, Generator, Sequence

from std import _bindings, _scope, _subscription
from std._steps import NeedsBody, require_body, require_step
from std.effect import (
    Catch,
    Effect,
    Provides,
    Scope,
    entered,
    settled,
)
from std.record import record, stateful
from std.result import Err, Ok, Result
from std.schedule import Schedule
from std.stream import Pipeline, Stream

type _Work[T, E, R] = Effect[T, E, R] | Result[T, E] | T
type _Body[A, B, E, R] = Callable[[A], _Work[B, E, R]] | Pipeline[A, B, E, R]


def _plan[A, B, E, R](source: A, body: _Body[A, B, E, R]) -> Effect[B, E, R]:
    return settled(Ok(source)) >> body


@NeedsBody.register
@final
class Provider[I, E = Never, R = Never]:
    __slots__: Sequence[str] = ("_services",)

    def __init__(self, services: Provides[I, E, R], /) -> None:
        self._services: Final = services

    @overload
    def __call__[B, F](self, body: Effect[B, F], /) -> Effect[B, E | F, R]: ...

    @overload
    def __call__[B, F, Rest = Never](
        self,
        body: Effect[B, F, I | Rest],
        /,
    ) -> Effect[B, E | F, R | Rest]: ...

    @overload
    def __call__[B, F](self, body: Stream[B, F], /) -> Stream[B, E | F, R]: ...

    @overload
    def __call__[B, F, Rest = Never](
        self,
        body: Stream[B, F, I | Rest],
        /,
    ) -> Stream[B, E | F, R | Rest]: ...

    @overload
    def __call__[A, B, F = Never](
        self,
        body: _Body[A, B, F, Never],
        /,
    ) -> Pipeline[A, B, E | F, R]: ...

    @overload
    def __call__[A, B, F = Never, Rest = Never](
        self,
        body: _Body[A, B, F, I | Rest],
        /,
    ) -> Pipeline[A, B, E | F, R | Rest]: ...

    def __call__[A, B, F, Rest](
        self,
        body: Effect[B, F, I | Rest]
        | Stream[B, F, I | Rest]
        | _Body[A, B, F, I | Rest],
        /,
    ) -> (
        Effect[B, E | F, R | Rest]
        | Stream[B, E | F, R | Rest]
        | Pipeline[A, B, E | F, R | Rest]
    ):
        match body:
            case Effect():
                return self._services.provide(body)
            case Stream():
                return Stream(
                    partial(
                        _subscription.managed,
                        body.subscribed,
                        around=self._services.provide,
                    )
                )
            case _:
                require_step(body, Pipeline)

                def bound(value: A) -> Effect[B, E | F, R | Rest]:
                    plan: Effect[B, F, I | Rest] = _plan(value, body)
                    return self._services.provide(plan)

                return Pipeline(bound)


def _segment[A, B, I, E, R, F, Rest](
    bind: Callable[[A], Provides[I, E, R]],
    body: _Body[A, B, F, I | Rest],
    /,
) -> Pipeline[A, B, E | F, R | Rest]:
    def bound(value: A) -> Effect[B, E | F, R | Rest]:
        plan: Effect[B, F, I | Rest] = _plan(value, body)
        return bind(value).provide(plan)

    return Pipeline(bound)


@NeedsBody.register
@final
@stateful
class Derived[A, I, E, R]:
    bind: Callable[[A], Provides[I, E, R]]

    @overload
    def __call__[B, F = Never](
        self,
        body: Callable[[A], Effect[B, F]] | Pipeline[A, B, F],
        /,
    ) -> Pipeline[A, B, E | F, R]: ...

    @overload
    def __call__[B, F = Never, Rest = Never](
        self,
        body: _Body[A, B, F, I | Rest],
        /,
    ) -> Pipeline[A, B, E | F, R | Rest]: ...

    def __call__[B, F = Never, Rest = Never](
        self,
        body: _Body[A, B, F, I | Rest],
        /,
    ) -> Pipeline[A, B, E | F, R | Rest]:
        require_step(body, Pipeline)
        return _segment(self.bind, body)


@NeedsBody.register
@final
class Capability[T, I]:
    __slots__: Sequence[str] = ("_key",)

    def __init__(self, tag: type[I], shape: type[T], /) -> None:
        self._key: Final = _bindings.Key(tag=tag, shape=shape)

    @property
    def _effect(self) -> Effect[T, Never, Self]:
        return Effect(self._key.requested)

    def _built_by[E, Rest = Never](
        self,
        build: Effect[T, E, Scope | Rest],
    ) -> Provides[Self, E, Rest]:
        return Provides(_bindings.Build(key=self._key, build=build))

    def __iter__(self) -> Generator[Effect[T, Never, Self], None, T]:
        return iter(self._effect)

    def __rshift__[B, E = Never, R = Never](
        self,
        following: _Body[T, B, E, R],
        /,
    ) -> Effect[B, E, Self | R]:
        return self._effect >> following

    def _fixed(self, value: T, /) -> Provides[Self]:
        ready = settled(Ok(value))
        return self._built_by(ready)

    def provides(self, value: T, /) -> Provider[Self]:
        return Provider(self._fixed(value))

    def built_by[E, R = Never](
        self,
        acquire: Effect[T, E, Scope | R],
        /,
    ) -> Provider[Self, E, R]:
        return Provider(self._built_by(acquire))

    def managed[**P](
        self,
        acquire: Callable[P, T],
        release: Callable[[T], object],
        /,
    ) -> Callable[P, Provider[Self]]:
        @contextmanager
        def resource(*args: P.args, **kwargs: P.kwargs) -> Generator[T]:
            with ExitStack() as exits:
                value = acquire(*args, **kwargs)
                _ = exits.callback(release, value)
                yield value

        def configure(*args: P.args, **kwargs: P.kwargs) -> Provider[Self]:
            build: Effect[T, Never, Scope] = entered(
                partial(resource, *args, **kwargs), catching=()
            )
            return self.built_by(build)

        return configure

    @overload
    def __call__[B, F](
        self,
        body: Pipeline[T, B, F],
        /,
    ) -> Pipeline[T, B, F]: ...

    @overload
    def __call__[B, F = Never, Rest = Never](
        self,
        body: _Body[T, B, F, Self | Rest],
        /,
    ) -> Pipeline[T, B, F, Rest]: ...

    def __call__[B, F = Never, Rest = Never](
        self,
        body: _Body[T, B, F, Self | Rest],
        /,
    ) -> Pipeline[T, B, F, Rest]:
        require_step(body, Pipeline)
        return _segment(self._fixed, body)

    @overload
    def __getitem__[A, E = Never](
        self,
        derive: _Body[A, T, E, Scope],
        /,
    ) -> Derived[A, Self, E, Never]: ...

    @overload
    def __getitem__[A, E = Never, R = Never](
        self,
        derive: _Body[A, T, E, Scope | R],
        /,
    ) -> Derived[A, Self, E, R]: ...

    @overload
    def __getitem__(self, value: T, /) -> Provider[Self]: ...

    def __getitem__[A, E, R](
        self,
        value: _Body[A, T, E, Scope | R] | T,
        /,
    ) -> Derived[A, Self, E, R] | Provider[Self]:
        match value:
            case Pipeline():
                pass
            case _ if not callable(value):
                return self.provides(value)
            case _:
                pass

        derive = cast("_Body[A, T, E, Scope | R]", value)
        require_body(derive)

        def bind(source: A) -> Provides[Self, E, R]:
            build: Effect[T, E, Scope | R] = _plan(source, derive)
            return self._built_by(build)

        return Derived(bind=bind)


@overload
def capability[T](tag: type[T], /) -> Capability[T, T]: ...


@overload
def capability[T, I](tag: type[I], shape: type[T], /) -> Capability[T, I]: ...


def capability[T, I](
    tag: type[I],
    shape: type[T] | None = None,
    /,
) -> Capability[T, I] | Capability[I, I]:
    if shape is None:
        return Capability(tag, tag)
    return Capability(tag, shape)


@NeedsBody.register
@final
@record
class _Retry[S]:
    schedule: Schedule[S]
    kinds: Catch[object]

    def _matches(self, result: Result[object, object]) -> bool:
        return isinstance(result, Err) and isinstance(result.error, self.kinds)

    def _applied[T, E, R](self, work: Effect[T, E, R]) -> Effect[T, E, R | S]:
        return Effect(
            partial(
                _scope.rerun,
                work,
                delays=self.schedule.steps,
                again=self._matches,
            )
        )

    @overload
    def __call__[T, E, R](
        self,
        body: Effect[T, E, R],
        /,
    ) -> Effect[T, E, R | S]: ...

    @overload
    def __call__[A, T, E, R = Never](
        self,
        body: Callable[[A], Effect[T, E, R] | Result[T, E]]
        | Pipeline[A, T, E, R],
        /,
    ) -> Pipeline[A, T, E, R | S]: ...

    def __call__[A, T, E, R = Never](
        self,
        body: Effect[T, E, R]
        | Callable[[A], Effect[T, E, R] | Result[T, E]]
        | Pipeline[A, T, E, R],
        /,
    ) -> Effect[T, E, R | S] | Pipeline[A, T, E, R | S]:
        match body:
            case Effect():
                return self._applied(body)
            case _:
                pass

        require_step(body, Pipeline)

        def bound(value: A) -> Effect[T, E, R | S]:
            work: Effect[T, E, R] = _plan(value, body)
            return self._applied(work)

        return Pipeline(bound)


@NeedsBody.register
@final
@record
class _Retrying:
    kinds: Catch[object]

    def __call__(self, *, on: Catch[object]) -> _Retrying:
        return replace(self, kinds=on)

    def __getitem__[S](self, schedule: Schedule[S], /) -> _Retry[S]:
        return _Retry(schedule=schedule, kinds=self.kinds)


retry: Final = _Retrying(kinds=object)
