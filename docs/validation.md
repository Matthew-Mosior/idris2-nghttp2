# Validation

Local environment: Linux x86_64, nghttp2 1.64.0.

Executed successfully:

- C11 shared library build with compiler warnings enabled.
- Native test suite with -Wall, -Wextra, -Wpedantic and -Werror.
- AddressSanitizer and UndefinedBehaviorSanitizer on the shim and tests,
  with LeakSanitizer disabled due to the restricted execution environment.
- 150000 bytes of DATA transferred independently in each direction.
- Native bounded queue overflow and poisoned session handling.

Not executed:

- Idris2 compilation and Pack test suite, because neither Idris2 nor Pack
  is installed in the execution environment.
- macOS native or Idris2 tests.
- GitHub Actions jobs.
- External HTTP/2 interoperability, h2spec or network/TLS tests.

The nghttp2 dependency was dynamically linked and was not rebuilt with
sanitizers. Treat the initial package as a development snapshot pending
the Idris2 and macOS checks.

## Asynchronous driver addition

The existing native suite was rerun successfully on Linux with nghttp2
1.64.0 and -Werror after adding nghttp2-async. The native C source and
low-level Idris2 modules were left unchanged.

The new Idris2 package and in-memory asynchronous tests are included
but have not been compiled or executed in this environment because
Idris2 and Pack are not installed. The CI workflow now includes both.
The prior low-level build and tests were confirmed by the maintainer on
their machine. The new macOS and CI builds remain unverified.
