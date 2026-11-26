from enum import StrEnum


class TeamRole(StrEnum):
    ADMIN = "org:admin"
    ANALYST = "org:analyst"
    REVIEWER = "org:reviewer"
    MEMBER = "org:member"
