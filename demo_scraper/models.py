from dataclasses import dataclass


@dataclass(frozen=True)
class Job:
    company: str
    title: str
    location: str
    source: str
    external_id: str
    description: str

    @property
    def stable_key(self) -> str:
        return f"{self.source}:{self.external_id}"


@dataclass(frozen=True)
class Review:
    stable_key: str
    score: int
    label: str
    reason: str
