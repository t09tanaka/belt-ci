### Changed

- When a docker control command fails, the error now carries up to three lines of its stderr (each cut to 200 characters), for example `Error response from daemon: ... port is already allocated`. Lines that hold `password`, `token`, `auth`, `secret`, `credential`, `bearer` or an API-key word, or a value given to the command with `-e`, are withheld; the rest of the output is still not shown. Starting or pulling a service image names the service in the error (`start service <id>`, `pull <image> for service <id>`).
