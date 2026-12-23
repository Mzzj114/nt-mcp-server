# Real robot network setup

Use this guide when connecting live to a real robot instead of the sim. The laptop needs two separate paths so the agent reaches robot NetworkTables while keeping internet access.

## Topology

- **Preferred layout.** Run an ethernet cable from the laptop to the radio, leaving Wi-Fi free for the internet. A USB ethernet adapter works as the second interface too.
- Robot networks use `10.TE.AM.x`, where `TE.AM` is the team number, `.1` is the radio, and `.2` is the roboRIO.
- `python -m robotpy deploy` does not require the Driver Station. A dev laptop can deploy while a second laptop runs the Driver Station on the same network.

## Static routing

Add a static route so traffic for `10.0.0.0/8` leaves through the robot adapter while all other traffic stays on the default internet route. Run every routing command as an administrator. Replace `<gateway>` with the robot adapter's gateway, and replace `<idx>` or `"<service>"` with the robot adapter's identifier.

### Windows 11

Inspect your adapters in an elevated terminal first:

```cmd
ipconfig
route print -4
```

`ipconfig` shows the robot adapter's IPv4 address, subnet mask, and gateway. `route print -4` lists the interface index as `Idx`.

Add a persistent route that survives reboots, or omit `-p` for a temporary route:

```cmd
route -p add 10.0.0.0 mask 255.0.0.0 <gateway> IF <idx>
```

To route only the roboRIO IP, use `10.TE.AM.2 mask 255.255.255.255`.

### macOS

Find the exact network service name for the robot adapter and use it verbatim:

```bash
networksetup -listallnetworkservices
```

Add a persistent route:

```bash
sudo networksetup -setadditionalroutes "<service>" 10.0.0.0 255.0.0.0 <gateway>
```

Append extra `<network> <mask> <gateway>` triplets on the same command for additional routes. For a temporary route that clears on reboot, run `sudo route add -net 10.0.0.0 <gateway> 255.0.0.0`.

## Verify and connect

- On Windows, confirm the route under persistent routes with `route print`, then run `ping 10.TE.AM.2`.
- On macOS, confirm the robot gateway and interface with `route get 10.TE.AM.2`, then run `ping 10.TE.AM.2`.

Save your current routing table before making changes (`route print` on Windows, `netstat -rn` on macOS) so you can revert if traffic breaks. Once `ping` replies, call `nt_connect` with `team_number` or `server_ip="10.TE.AM.2"` and continue in `automated-workflow.md`.
