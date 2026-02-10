"""Custom Dagster resource wrapping the Bluesky AT Protocol API.

Provides authenticated access to the Bluesky API with session caching
to minimize login calls against rate limits (30 sessions/5min, 300/day).
"""

import logging
import os
from typing import TYPE_CHECKING, Optional

import dagster as dg
from atproto import Client

if TYPE_CHECKING:
    from atproto_client import models

logger = logging.getLogger(__name__)


class ATProtoResource(dg.ConfigurableResource):
    """Dagster resource for interacting with the Bluesky AT Protocol API.

    Handles authentication with session caching to avoid exhausting
    the session rate limit. The cached session is stored on disk and
    reused across materializations.

    Args:
        login: Bluesky account handle or email.
        password: Bluesky app password.
        session_cache_path: Path to cache the session token.
    """

    login: str
    password: str
    session_cache_path: str = "atproto-session.txt"

    def _login(self, client: Client) -> None:
        """Authenticate the client, reusing a cached session if available."""
        if os.path.exists(self.session_cache_path):
            logger.info("Reusing cached AT Protocol session")
            with open(self.session_cache_path) as f:
                session_string = f.read()
            client.login(session_string=session_string)
        else:
            logger.info("Creating new AT Protocol session")
            client.login(login=self.login, password=self.password)
            session_string = client.export_session_string()
            with open(self.session_cache_path, "w") as f:
                f.write(session_string)

    def get_client(self) -> Client:
        """Return an authenticated AT Protocol client.

        Returns:
            Client: An authenticated atproto Client instance.
        """
        client = Client()
        self._login(client)
        return client


def get_all_starter_pack_members(
    client: Client, starter_pack_uri: str
) -> list:
    """Retrieve all members of a Bluesky starter pack.

    Args:
        client: Authenticated AT Protocol client.
        starter_pack_uri: AT URI of the starter pack.

    Returns:
        List of starter pack member records.
    """
    response = client.app.bsky.graph.get_starter_pack(
        {"starter_pack": starter_pack_uri}
    )
    return _get_all_list_members(client, response.starter_pack.list.uri)


def _get_all_list_members(client: Client, list_uri: str) -> list:
    """Paginate through all members of a Bluesky list.

    Args:
        client: Authenticated AT Protocol client.
        list_uri: AT URI of the list.

    Returns:
        List of all list member records.
    """
    cursor = None
    members = []
    while True:
        response = client.app.bsky.graph.get_list(
            {"list": list_uri, "cursor": cursor, "limit": 100}
        )
        members.extend(response.items)
        if not response.cursor:
            break
        cursor = response.cursor
    return members


def get_all_feed_items(
    client: Client, actor: str
) -> list["models.AppBskyFeedDefs.FeedViewPost"]:
    """Retrieve all feed items for a given Bluesky actor with retry logic.

    Uses tenacity for automatic retry with backoff when rate limits are hit.
    Retries up to 5 times with a 2.5-minute wait between attempts.

    Args:
        client: Authenticated AT Protocol client.
        actor: Actor DID (decentralized identifier).

    Returns:
        List of FeedViewPost objects for the actor.
    """
    import math

    import tenacity

    @tenacity.retry(
        stop=tenacity.stop_after_attempt(5),
        wait=tenacity.wait_fixed(math.ceil(60 * 2.5)),
    )
    def _get_feed_with_retries(
        client: Client, actor: str, cursor: Optional[str]
    ):
        return client.get_author_feed(actor=actor, cursor=cursor, limit=100)

    feed = []
    cursor = None
    while True:
        data = _get_feed_with_retries(client, actor, cursor)
        feed.extend(data.feed)
        cursor = data.cursor
        if not cursor:
            break

    return feed
