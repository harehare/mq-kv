# Run from the repository root after `cargo build --release`, with `redis-cli`
# or `valkey-cli` installed:
#   vhs assets/demo.tape && cp assets/demo.gif docs/assets/demo.gif
Output "assets/demo.gif"

Require redis-cli

Set Shell "zsh"
# Narrow and large, so that it can be read where it is shown small.
Set FontSize 20
Set Width 800
Set Height 720
Set TypingSpeed 50ms
Set FontFamily "JetBrainsMonoNL Nerd Font Mono"
Set Padding 16
Set WindowBar Colorful
Set Framerate 20
Set Theme { "name": "mq-kv", "background": "#14110a", "foreground": "#f5f2ea", "cursor": "#f8c200", "selection": "#2e2714", "black": "#14110a", "red": "#ff8a80", "green": "#a5d67b", "yellow": "#f8c200", "blue": "#7cc7f0", "magenta": "#cea0e6", "cyan": "#7cc7f0", "white": "#f5f2ea", "brightBlack": "#776c49", "brightRed": "#ff8a80", "brightGreen": "#a5d67b", "brightYellow": "#f8c200", "brightBlue": "#7cc7f0", "brightMagenta": "#cea0e6", "brightCyan": "#7cc7f0", "brightWhite": "#ffffff" }

Hide
Type `export PATH="$PWD/target/release:$PATH" PS1='%F{yellow}❯%f ' && unsetopt BANG_HIST && export HOME=$(mktemp -d) COLORTERM=truecolor`
Enter
Type "mq-kv --port 6399 >/dev/null 2>&1 &"
Enter
Sleep 500ms
Type "redis-cli -p 6399 < assets/demo-data.txt >/dev/null && clear"
Enter
Sleep 1s
Show

Type "mq-kv cli -p 6399"
Sleep 500ms
Enter
Sleep 2s

# Strings and hashes, as with redis-cli
Type "GET greeting"
Enter
Sleep 1.2s
# Tab completes command names
Type "hgeta"
Tab
Sleep 800ms
Type " user:1"
Enter
Sleep 2s

Type "ZREVRANGE leaderboard 0 -1 WITHSCORES"
Enter
Sleep 2s

# Markdown is queried by section
Type "clear"
Enter
Type "MD.TOC docs:readme"
Enter
Sleep 1.5s
Type "MD.SECTION docs:readme Usage"
Enter
Sleep 2s

# Agent memory
Type `MEM.SEARCH agent:notes "written in Rust"`
Enter
Sleep 2.5s

Type "exit"
Enter
Sleep 800ms

# One command, for scripts
Type "mq-kv cli -p 6399 ZSCORE leaderboard alice"
Sleep 500ms
Enter
Sleep 2s

# Or each line that is piped in
Type `echo "LLEN queue:jobs" | mq-kv cli -p 6399`
Sleep 500ms
Enter
Sleep 2.5s

Hide
Type "kill %1"
Enter
Sleep 500ms
