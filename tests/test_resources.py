"""Tests for the ATProtoResource and helper functions."""

from unittest.mock import MagicMock, patch

from src.resources.atproto_resource import (
    ATProtoResource,
    _get_all_list_members,
)


def test_atproto_resource_get_client_new_session():
    """Test that a new session is created when no cache exists."""
    resource = ATProtoResource(
        login="test@example.com",
        password="test-password",
        session_cache_path="/tmp/test-session-nonexistent.txt",
    )

    with patch("src.resources.atproto_resource.Client") as MockClient:
        mock_client = MagicMock()
        MockClient.return_value = mock_client
        mock_client.export_session_string.return_value = "session-token"

        with patch("builtins.open", create=True):
            with patch("os.path.exists", return_value=False):
                client = resource.get_client()

        mock_client.login.assert_called_once_with(
            login="test@example.com", password="test-password"
        )


def test_get_all_list_members_pagination():
    """Test that list member pagination works correctly."""
    mock_client = MagicMock()

    # First page returns items + cursor, second page returns items + no cursor
    page1 = MagicMock()
    page1.items = ["member1", "member2"]
    page1.cursor = "next-page"

    page2 = MagicMock()
    page2.items = ["member3"]
    page2.cursor = None

    mock_client.app.bsky.graph.get_list.side_effect = [page1, page2]

    result = _get_all_list_members(mock_client, "at://test/list/1")

    assert len(result) == 3
    assert result == ["member1", "member2", "member3"]
    assert mock_client.app.bsky.graph.get_list.call_count == 2
