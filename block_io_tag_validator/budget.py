from collections import OrderedDict, deque
from typing import Any, Iterable, Iterator


class BoundedRing:
    def __init__(self, capacity: int):
        if not isinstance(capacity, int) or capacity <= 0:
            raise ValueError("capacity must be a positive integer")
        self.capacity = capacity
        self._items: deque[Any] = deque(maxlen=capacity)
        self.total_appended = 0
        self.evicted = 0

    def append(self, item: Any) -> None:
        if len(self._items) == self.capacity:
            self.evicted += 1
        self._items.append(item)
        self.total_appended += 1

    def extend(self, items: Iterable[Any]) -> None:
        for item in items:
            self.append(item)

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[Any]:
        return iter(self._items)

    def list(self) -> list[Any]:
        return list(self._items)

    def latest(self) -> Any | None:
        return self._items[-1] if self._items else None

    def snapshot(self) -> dict[str, int]:
        return {
            "capacity": self.capacity,
            "current": len(self._items),
            "total_appended": self.total_appended,
            "evicted": self.evicted,
        }


class BoundedLruTable:
    def __init__(self, capacity: int):
        if not isinstance(capacity, int) or capacity <= 0:
            raise ValueError("capacity must be a positive integer")
        self.capacity = capacity
        self._items: OrderedDict[str, Any] = OrderedDict()
        self.total_put = 0
        self.evicted = 0

    def put(self, key: str, value: Any) -> None:
        self.total_put += 1
        if key in self._items:
            self._items.move_to_end(key)
            self._items[key] = value
            return
        if len(self._items) >= self.capacity:
            self._items.popitem(last=False)
            self.evicted += 1
        self._items[key] = value

    def get(self, key: str, default: Any = None) -> Any:
        if key not in self._items:
            return default
        self._items.move_to_end(key)
        return self._items[key]

    def __contains__(self, key: object) -> bool:
        return key in self._items

    def __len__(self) -> int:
        return len(self._items)

    def keys(self) -> list[str]:
        return list(self._items.keys())

    def items(self) -> list[tuple[str, Any]]:
        return list(self._items.items())

    def snapshot(self) -> dict[str, int]:
        return {
            "capacity": self.capacity,
            "current": len(self._items),
            "total_put": self.total_put,
            "evicted": self.evicted,
        }
