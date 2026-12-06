from fastapi import HTTPException, Request, Response
from fastapi_login import LoginManager
from passlib.context import CryptContext
from ccdexplorer.mongodb import MongoMotor

from ccdexplorer.env import API_URL, LOGIN_SECRET

manager = LoginManager(
    LOGIN_SECRET,  # type: ignore
    "/auth/login",
    use_cookie=True,
    cookie_name="api.ccdexplorer.io",
    use_header=False,
)
pwd_context = CryptContext(schemes=["bcrypt"])


def set_session_cookie(response: Response, token: str) -> None:
    """The api's login cookie, with the flags fastapi_login leaves off.

    HttpOnly was all it set. Secure keeps it off plain http wherever the api
    is served over https (a local http api would never see it come back
    otherwise), and SameSite=Lax means another site's form or script cannot
    make the browser attach it to a POST.
    """
    response.set_cookie(
        key=manager.cookie_name,
        value=token,
        httponly=True,
        secure=str(API_URL).startswith("https://"),
        samesite="lax",
        path="/",
    )


async def require_htmx(request: Request) -> None:
    """Only a request made by the page's own htmx gets to change an account.

    A form or fetch from another site cannot add a custom header without a
    CORS preflight, which this api does not grant for them -- so this is a
    second wall behind SameSite for the routes that change plans and keys.
    """
    if request.headers.get("hx-request") != "true":
        raise HTTPException(status_code=403, detail="Forbidden.")


@manager.user_loader()
async def query_user(api_account_id: str, mongomotor: MongoMotor):
    """ """
    db = mongomotor.utilities_db
    result = await db["api_api_keys"].find({"api_account_id": api_account_id}).to_list(length=1)

    if result:
        return result
    else:
        raise HTTPException(
            status_code=404,
            detail=f"User with api_account_id {api_account_id} is not found.",
        )


#: The policy for a password being chosen, never for one being checked:
#: passwords stored before it still log in.
PASSWORD_MIN_CHARACTERS = 8
#: bcrypt reads no further; whatever comes after would never be checked.
PASSWORD_MAX_BYTES = 72


def password_problem(password: str) -> str | None:
    """Why a new password cannot be used, as the form shows it, or None."""
    if "\x00" in password:
        return "that password cannot be used. Please choose another."
    if len(password) < PASSWORD_MIN_CHARACTERS:
        return f"please choose a password of at least {PASSWORD_MIN_CHARACTERS} characters."
    if len(password.encode("utf-8")) > PASSWORD_MAX_BYTES:
        return (
            f"please choose a password of at most {PASSWORD_MAX_BYTES} characters"
            " (fewer if it has accents or symbols)."
        )
    return None


def hash_password(plaintext: str):
    """
    Hashes the plaintext password using bcrypt

    Args:
        plaintext: The password in plaintext

    Returns:
        The hashed password, including salt and algorithm information
    """
    return pwd_context.hash(plaintext)


def verify_password(plaintext: str, hashed: str):
    """
    Checks the plaintext password against the provided hashed password

    Args:
        plaintext: The password as provided by the user
        hashed: The password as stored in the db

    Returns:
        True if the passwords match. False, not an exception, for a password
        bcrypt refuses (a NUL byte, more than 4096 characters): it cannot be
        the right one, and the exception was an unhandled 500 an outsider
        could trigger for any account, with the user document in its frames.
    """
    try:
        return pwd_context.verify(plaintext, hashed)
    except ValueError:
        return False
