## [1.0.1](https://github.com/CoCreateJS/send/compare/v1.0.0...v1.0.1) (2026-12-13)


### Bug Fixes

* route Send payloads through injected runtime ([9a352a6](https://github.com/CoCreateJS/send/commit/9a352a6909691f0bcbb2cd9f0f1754d4f8d22702))
* use CoCreate browser namespace for Send runtime ([48e99a8](https://github.com/CoCreateJS/send/commit/48e99a869a64a9180bff6334d13f1639d4f2dd41))

# 1.0.0 (2026-12-11)


### Bug Fixes

* enable automated semantic release and npm publishing ([0b734d4](https://github.com/CoCreateJS/send/commit/0b734d47cb979d3394df2eef9705eda481c77e16))


### Features

* add dynamic transport fallback ([7ff6015](https://github.com/CoCreateJS/send/commit/7ff60155037e33e95e0206331f5550a79f649c9a))
* create standalone CoCreate Send module ([c185c09](https://github.com/CoCreateJS/send/commit/c185c09830cc6dc52bdf077ce4aa892469bedce5))
* move distributed routing into Send ([36b8cb6](https://github.com/CoCreateJS/send/commit/36b8cb69eb1a3b60add4bc4587f3865be602a8af))

# Changelog

## 1.0.0

- Create the standalone CoCreate Send module.
- Add injected client and server initialization with Socket and HTTP transports.
- Move server-side destination discovery, selector handling and endpoint resolution into shared Send core.
- Add local and remote Socket/HTTP routing with route tracking and response forwarding.
- Use environment-specific package entry points directly.
- Export named and default initializers, preserve runtime method context, and fall back to available transports.
