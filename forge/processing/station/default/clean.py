import typing
from forge.processing.clean.filter import StationFileFilter


# Forge uses this list only when a station has no clean.py filter of its own.
# Station-specific filters, such as those for BND, BOS, and CLAMPS, take precedence.
# For stations using this list, a Radiation pass includes files tagged both
# "radiation" and "met". Aerosol-only files still require an Aerosol pass.
_RADIATION_MET_STATIONS = frozenset({
    "bos",
    "bnd",
    "dra",
    "fiaq",
    "fpe",
    "gcr",
    "inl",
    "inlsurf",
    "psu",
    "sxf",
    "clamps3",
    "clamps4",
    "fiaq",
})


class SingleProfileEditing(StationFileFilter):
    def profile_accepts_file(self, _profile: str, _file) -> bool:
        return True

    def profile_filter_tags(self, profile: str, tags: typing.Set[str]) -> typing.Optional[bool]:
        return True


class ProfileTagEditing(StationFileFilter):
    TAGS_REQUIRES_PROFILE: typing.List[typing.Tuple[typing.Set[str], str]] = [
        (frozenset({"met"}), "met"),
        (frozenset({"ozone"}), "ozone"),
        (frozenset({"radiation"}), "radiation"),
    ]
    CATCH_ALL_PROFILE: str = "aerosol"

    def profile_filter_tags(self, profile: str, tags: typing.Set[str]) -> typing.Optional[bool]:
        for require_tags, profile_match in self.TAGS_REQUIRES_PROFILE:
            if require_tags.issubset(tags):
                return profile_match == profile
        return profile == self.CATCH_ALL_PROFILE

    def profile_accepts_file(self, profile: str, file) -> bool:
        result = self.profile_filter_tags(profile, self.file_tags(file))
        if result is not None:
            return result
        return profile == self.CATCH_ALL_PROFILE


class RadiationMetProfileEditing(ProfileTagEditing):
    def profile_filter_tags(self, profile: str, tags: typing.Set[str]) -> typing.Optional[bool]:
        if profile == "radiation" and {"met", "radiation"}.issubset(tags):
            return True
        return super().profile_filter_tags(profile, tags)


def filter(station: str, start: int, end: int) -> StationFileFilter:
    if station in _RADIATION_MET_STATIONS:
        return RadiationMetProfileEditing()
    return SingleProfileEditing()
