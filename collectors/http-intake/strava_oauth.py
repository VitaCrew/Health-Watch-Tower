"""Strava OAuth token format and account binding."""

from oauth_tokens import RotatingTokens, WrongAccount, valid_token
from send import DeliveryError

TOKEN_URL = "https://www.strava.com/oauth/token"


class WrongAthlete(WrongAccount):
    """A valid Strava token belongs to an unexpected athlete."""


class StravaTokens(RotatingTokens):
    provider = "Strava"
    token_url = TOKEN_URL
    account_field = "athlete_id"
    wrong_account = WrongAthlete

    def __init__(self, path, client_id, client_secret, athlete, **options):
        if not valid_token(client_id) or not client_id.isdigit():
            raise DeliveryError("set the numeric STRAVA_CLIENT_ID")
        super().__init__(path, client_id, client_secret, athlete, **options)

    def account_id(self, data):
        athlete = super().account_id(data)
        if athlete is None and isinstance(data.get("athlete"), dict):
            athlete = data["athlete"].get("id")
        return athlete
