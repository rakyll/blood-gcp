# Contributing

## Development

```sh
./test.sh                          # all tests; its first lines say what it needs
blood run examples.auth.main       # checks this machine's credentials; free
blood run gcp_tests.ping.main      # calls Google without auth; free
tools/generate.sh                  # regenerates internal/googleapis
```
