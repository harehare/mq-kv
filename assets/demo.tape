# Run from the repository root after `cargo build --release`, with `redis-cli`
# or `valkey-cli` installed:
#   vhs assets/demo.tape && cp assets/demo.gif docs/assets/demo.gif
Output "assets/demo.gif"

Require redis-cli

Set Shell "zsh"
Set FontSize 16
Set Width 1200
Set Height 700
Set TypingSpeed 50ms
Set FontFamily "JetBrainsMonoNL Nerd Font Mono"
Set Padding 16
Set WindowBar Colorful
Set Framerate 20
Set Theme { "name": "mq-kv", "background": "#14110a", "foreground": "#f5f2ea", "cursor": "#f8c200", "selection": "#2e2714", "black": "#14110a", "red": "#ff8a80", "green": "#a5d67b", "yellow": "#f8c200", "blue": "#7cc7f0", "magenta": "#cea0e6", "cyan": "#7cc7f0", "white": "#f5f2ea", "brightBlack": "#776c49", "brightRed": "#ff8a80", "brightGreen": "#a5d67b", "brightYellow": "#f8c200", "brightBlue": "#7cc7f0", "brightMagenta": "#cea0e6", "brightCyan": "#7cc7f0", "brightWhite": "#ffffff" }

Hide
Type `export PATH="$PWD/target/release:$PATH" PS1='%F{yellow}❯%f ' && unsetopt BANG_HIST`
Enter
Type "mq-kv --port 6399 >/dev/null 2>&1 &"
Enter
Sleep 500ms
Type "redis-cli -p 6399 < assets/demo-data.txt >/dev/null && clear"
Enter
Sleep 1s
Show

Type "mq-kv tui 127.0.0.1:6399"
Sleep 500ms
Enter
Sleep 2s

# Browse: each type is shown in its own way
Type "j"
Sleep 1.2s
Type "j"
Sleep 1.2s
Type "j"
Sleep 1.2s
Type "j"
Sleep 1.2s

# Filter by name
Type "/"
Sleep 300ms
Type "user:"
Enter
Sleep 1.5s
Type "j"
Sleep 1.5s
Escape
Sleep 800ms

# Run commands
Type ":"
Sleep 300ms
Type "ZREVRANGE leaderboard 0 -1 WITHSCORES"
Enter
Sleep 2s
Type ":"
Sleep 300ms
Type "MD.SECTION docs:readme Install"
Enter
Sleep 2s
Type ":"
Sleep 300ms
Type `MEM.SEARCH agent:notes "which language"`
Enter
Sleep 2.5s

Type "q"
Sleep 1s

Hide
Type "kill %1"
Enter
Sleep 500ms
