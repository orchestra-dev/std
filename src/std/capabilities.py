from contextlib import ExitStack, contextmanager
from dataclasses import replace
from functools import partial
from typing import Final, Never, cast, final, overload
lazy from collections.abc import Callable, Generator, Sequence

from std import _bindings, _scope, _subscription
from std._steps import NeedsBody, require_body, require_step
from std.effect import (
    Catch,
    Effect,
    Provides,
    Random,
    Scope,
    entered,
    settled,
)
from std.record import record, stateful
from std.result import Err, Ok, Result
from std.schedule import Schedule
from std.stream import PipelineStep, Stream, step

type _Work[T, E, R] = Effect[T, E, R] | Result[T, E] | T


def _plan[A, B, E, R](
    source: A, body: Callable[[A], _Work[B, E, R]]
) -> Effect[B, E, R]:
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
        self, body: Effect[B, F, I | Rest], /
    ) -> Effect[B, E | F, R | Rest]: ...

    @overload
    def __call__[B, F](self, body: Stream[B, F], /) -> Stream[B, E | F, R]: ...

    @overload
    def __call__[B, F, Rest = Never](
        self, body: Stream[B, F, I | Rest], /
    ) -> Stream[B, E | F, R | Rest]: ...

    @overload
    def __call__[A, B, F = Never](
        self, body: Callable[[A], _Work[B, F, Never]], /
    ) -> PipelineStep[A, Effect[B, E | F, R]]: ...

    @overload
    def __call__[A, B, F = Never, Rest = Never](
        self, body: Callable[[A], _Work[B, F, I | Rest]], /
    ) -> PipelineStep[A, Effect[B, E | F, R | Rest]]: ...

    def __call__[A, B, F, Rest](
        self,
        body: Effect[B, F, I | Rest]
        | Stream[B, F, I | Rest]
        | Callable[[A], _Work[B, F, I | Rest]],
        /,
    ) -> (
        Effect[B, E | F, R | Rest]
        | Stream[B, E | F, R | Rest]
        | PipelineStep[A, Effect[B, E | F, R | Rest]]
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
                require_step(body)

                def bound(value: A) -> Effect[B, E | F, R | Rest]:
                    plan: Effect[B, F, I | Rest] = _plan(value, body)
                    return self._services.provide(plan)

                return step(bound)


def _segment[A, B, I, E, R, F, Rest](
    bind: Callable[[A], Provides[I, E, R]],
    body: Callable[[A], _Work[B, F, I | Rest]],
    /,
) -> PipelineStep[A, Effect[B, E | F, R | Rest]]:
    def bound(value: A) -> Effect[B, E | F, R | Rest]:
        plan: Effect[B, F, I | Rest] = _plan(value, body)
        return bind(value).provide(plan)

    return step(bound)


@NeedsBody.register
@final
@stateful
class Derived[A, I, E, R]:
    bind: Callable[[A], Provides[I, E, R]]

    @overload
    def __call__[B, F = Never](
        self, body: Callable[[A], Effect[B, F]], /
    ) -> PipelineStep[A, Effect[B, E | F, R]]: ...

    @overload
    def __call__[B, F = Never, Rest = Never](
        self, body: Callable[[A], _Work[B, F, I | Rest]], /
    ) -> PipelineStep[A, Effect[B, E | F, R | Rest]]: ...

    def __call__[B, F = Never, Rest = Never](
        self, body: Callable[[A], _Work[B, F, I | Rest]], /
    ) -> PipelineStep[A, Effect[B, E | F, R | Rest]]:
        require_step(body)
        return _segment(self.bind, body)


@NeedsBody.register
@final
class Capability[T, I]:
    __slots__: Sequence[str] = ("_shape", "_tag")

    def __init__(self, tag: type[I], shape: type[T], /) -> None:
        self._tag: Final = tag
        self._shape: Final = shape

    @property
    def _effect(self) -> Effect[T, Never, I]:
        return Effect(
            partial(_bindings.requested, self._tag, shape=self._shape)
        )

    def _built_by[E, Rest = Never](
        self, build: Effect[T, E, Scope | Rest]
    ) -> Provides[I, E, Rest]:
        return Provides(
            _bindings.Build(tag=self._tag, build=build, shape=self._shape)
        )

    def __iter__(self) -> Generator[Effect[T, Never, I], None, T]:
        return iter(self._effect)

    def __rshift__[B, E = Never, R = Never](
        self, following: Callable[[T], _Work[B, E, R]], /
    ) -> Effect[B, E, I | R]:
        return self._effect >> following

    def _fixed(self, value: T, /) -> Provides[I]:
        return self._built_by(settled(Ok(value)))

    def provides(self, value: T, /) -> Provider[I]:
        return Provider(self._fixed(value))

    def built_by[E, R = Never](
        self, acquire: Effect[T, E, Scope | R], /
    ) -> Provider[I, E, R]:
        return Provider(self._built_by(acquire))

    def managed[**P](
        self, acquire: Callable[P, T], release: Callable[[T], object], /
    ) -> Callable[P, Provider[I]]:
        @contextmanager
        def resource(*args: P.args, **kwargs: P.kwargs) -> Generator[T]:
            with ExitStack() as exits:
                value = acquire(*args, **kwargs)
                _ = exits.callback(release, value)
                yield value

        def configure(*args: P.args, **kwargs: P.kwargs) -> Provider[I]:
            build: Effect[T, Never, Scope] = entered(
                partial(resource, *args, **kwargs), catching=()
            )
            return self.built_by(build)

        return configure

    def __call__[B, F = Never, Rest = Never](
        self, body: Callable[[T], _Work[B, F, I | Rest]], /
    ) -> PipelineStep[T, Effect[B, F, Rest]]:
        require_step(body)
        return _segment(self._fixed, body)

    @overload
    def __getitem__[A, E = Never](
        self, derive: Callable[[A], _Work[T, E, Scope]], /
    ) -> Derived[A, I, E, Never]: ...

    @overload
    def __getitem__[A, E = Never, R = Never](
        self, derive: Callable[[A], _Work[T, E, Scope | R]], /
    ) -> Derived[A, I, E, R]: ...

    @overload
    def __getitem__(self, value: T, /) -> Provider[I]: ...

    def __getitem__[A, E, R](
        self, value: Callable[[A], _Work[T, E, Scope | R]] | T, /
    ) -> Derived[A, I, E, R] | Provider[I]:
        if not callable(value):
            return self.provides(value)

        require_body(value)
        derive = cast("Callable[[A], _Work[T, E, Scope | R]]", value)

        def bind(source: A) -> Provides[I, E, R]:
            build: Effect[T, E, Scope | R] = _plan(source, derive)
            return self._built_by(build)

        return Derived(bind=bind)


@overload
def capability[T](tag: type[T], /) -> Capability[T, T]: ...


@overload
def capability[T, I](tag: type[I], shape: type[T], /) -> Capability[T, I]: ...


def capability[T, I](
    tag: type[I], shape: type[T] | None = None, /
) -> Capability[T, I] | Capability[I, I]:
    if shape is None:
        return Capability(tag, tag)
    return Capability(tag, shape)


@NeedsBody.register
@final
@record
class _Retry:
    schedule: Schedule
    kinds: Catch[object]

    def _matches(self, result: Result[object, object]) -> bool:
        return isinstance(result, Err) and isinstance(result.error, self.kinds)

    def _applied[T, E, R](
        self, work: Effect[T, E, R]
    ) -> Effect[T, E, R | Random]:
        return Effect(
            partial(
                _scope.rerun,
                work,
                schedule=self.schedule,
                random=Random.need(),
                again=self._matches,
            )
        )

    @overload
    def __call__[T, E, R](
        self, body: Effect[T, E, R], /
    ) -> Effect[T, E, R | Random]: ...

    @overload
    def __call__[A, T, E, R = Never](
        self, body: Callable[[A], Effect[T, E, R] | Result[T, E]], /
    ) -> PipelineStep[A, Effect[T, E, R | Random]]: ...

    def __call__[A, T, E, R = Never](
        self,
        body: Effect[T, E, R] | Callable[[A], Effect[T, E, R] | Result[T, E]],
        /,
    ) -> Effect[T, E, R | Random] | PipelineStep[A, Effect[T, E, R | Random]]:
        if isinstance(body, Effect):
            return self._applied(body)

        require_step(body)

        def bound(value: A) -> Effect[T, E, R | Random]:
            work: Effect[T, E, R] = _plan(value, body)
            return self._applied(work)

        return step(bound)


@NeedsBody.register
@final
@record
class _Retrying:
    kinds: Catch[object]

    def __call__(self, *, on: Catch[object]) -> _Retrying:
        return replace(self, kinds=on)

    def __getitem__(self, schedule: Schedule, /) -> _Retry:
        return _Retry(schedule=schedule, kinds=self.kinds)


retry: Final = _Retrying(kinds=object)
