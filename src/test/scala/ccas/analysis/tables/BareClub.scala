package ccas.analysis.tables

import java.time.Instant

import ccas.api.misc.subtypes.{ClubId, ClubSlug}

/** A club with only what every club has. A test that needs more names it: `bareClub(…).copy(membersCount = …)`. */
def bareClub(clubId: ClubId, created: Instant, slug: ClubSlug, name: String): Club =
  Club(
    clubId,
    created,
    slug,
    name,
    membersCount = None,
    latestMatchAt = None,
    matchesReadAt = None,
    fetchedAt = None
  )
