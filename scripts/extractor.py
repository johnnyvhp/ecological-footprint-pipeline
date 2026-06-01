import json
import requests

from config import API_USER, API_KEY, BASE_URL, TYPES_URL

AUTH = (API_USER, API_KEY)


def _parse(response):
    return json.loads(response.text, parse_float=str)


def fetch_year(session, year):
    response = session.get(f"{BASE_URL}/{year}")
    response.raise_for_status()
    return _parse(response)


def fetch_types(session):
    response = session.get(TYPES_URL)
    response.raise_for_status()
    return _parse(response)


def create_session():
    session = requests.Session()
    session.auth = AUTH
    return session
