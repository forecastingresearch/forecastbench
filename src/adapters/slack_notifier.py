"""`SlackNotifier`: warnings posted to the team's Slack channel through `adapters.slack`."""

from dataclasses import dataclass


@dataclass(frozen=True)
class SlackNotifier:
    """`Notifier` on the Slack channel and bot token `adapters.keys` names."""

    def warn(self, message: str) -> None:
        """Post the message to the channel. A failed post is logged and not raised.

        Args:
          message (str): The warning, as the person reads it
        """
        # Imported when first called: the Slack SDK is slow to import, and most tasks post nothing.
        from . import slack

        slack.send_message(message=message)
