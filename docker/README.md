# Tests in Docker

`docker-compose.testing.yml` runs the tests of this package in an isolated stack, the way CI does: RabbitMQ on port 5672,
an AMQProxy whose broker is down on 5679 and one whose broker never answers on 5680, all on `localhost` and nothing
published on the host. Every checkout (a clone or a git worktree) runs under a project name of its own, so several can
run at the same time without touching each other.

## Run

From the repository root, on Linux, macOS or Git Bash on Windows:

```bash
sh docker/test.sh
sh docker/test.sh vendor/bin/phpunit --filter=IdleProbeTest
```

- Without a command it runs the suites CI runs (`Unit` and `Broker`); with one it runs that command in the same container
  instead.
- It builds the image when it is missing, runs `tests` in a compose project of this checkout (`SM_TEST_PROJECT` names
  it) and removes the stack again, so nothing stays behind outside the checkout. Its exit code is the one of the
  command.
- Every run installs the dependencies into this checkout (`vendor/`) when they are missing; `composer.lock` is not
  tracked, so the first run resolves the newest versions the constraints allow, as CI does.

## The image

`tests` runs in the image `image:` names, `sm-testing-<language>:<version>-<hash>`:

- `<version>` is the lowest PHP version of the CI matrix, the same as `VER` under `build.args`;
- `<hash>` is the first 12 hex digits of the SHA-256 of the Dockerfile with LF line endings:

```bash
sed 's/\r$//' docker/php-cli.Dockerfile | sha256sum | cut -c1-12
```

(`shasum -a 256` on macOS). `php-cli.Dockerfile` is the one of `salesmessage/core` with the extensions only this package
needs at its end. Everything that changes the image goes into the Dockerfile, never into `build.args`: any change gives a
new hash, so update `image:` with it, or the old image keeps being used.
