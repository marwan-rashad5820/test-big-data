"""Initialize Airflow 3.x Simple Auth Manager password file.
Creates admin user with password 'admin'."""
import os
import json
import logging

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)


def main():
    from werkzeug.security import generate_password_hash

    airflow_home = os.environ.get('AIRFLOW_HOME', '/opt/airflow')
    password_file = os.path.join(airflow_home, 'simple_auth_manager_passwords.json.generated')

    username = os.environ.get('AIRFLOW_ADMIN_USERNAME', 'admin')
    password = os.environ.get('AIRFLOW_ADMIN_PASSWORD', 'admin')

    # Simple Auth Manager stores PLAINTEXT passwords (hashed with werkzeug for comparison)
    hashed_pw = generate_password_hash(password, method='pbkdf2:sha256:260000')

    passwords = {}
    if os.path.exists(password_file):
        with open(password_file, 'r') as f:
            try:
                passwords = json.loads(f.read().strip() or '{}')
            except json.JSONDecodeError:
                pass

    # Check if user exists with correct password
    if username in passwords:
        log.info("User '%s' already exists in password file.", username)
        # Update password
        passwords[username] = hashed_pw
    else:
        passwords[username] = hashed_pw
        log.info("Added user '%s' to password file.", username)

    os.makedirs(airflow_home, exist_ok=True)
    with open(password_file, 'w') as f:
        json.dump(passwords, f)
        f.write('\n')

    log.info("Password file written: %s", password_file)


if __name__ == '__main__':
    main()
