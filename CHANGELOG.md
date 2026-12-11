# Changelog

## 1.0.0

- Create the standalone CoCreate Send module.
- Add injected client and server initialization with Socket and HTTP transports.
- Move server-side destination discovery, selector handling and endpoint resolution into shared Send core.
- Add local and remote Socket/HTTP routing with route tracking and response forwarding.
- Use environment-specific package entry points directly.
- Export named and default initializers, preserve runtime method context, and fall back to available transports.
