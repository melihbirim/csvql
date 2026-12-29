# bash completion for csvql
#
# Install (pick one):
#   source /path/to/csvql.bash                      # from ~/.bashrc
#   cp csvql.bash ~/.local/share/bash-completion/completions/csvql
#
# Keep the flag list in sync with `csvql --help`; tests/completions_test.zig
# fails when a documented flag is missing here.

_csvql() {
    local cur prev
    cur=${COMP_WORDS[COMP_CWORD]}
    prev=
    if [ "$COMP_CWORD" -gt 0 ]; then
        prev=${COMP_WORDS[COMP_CWORD-1]}
    fi
    COMPREPLY=()

    # `csvql install` takes only --print.
    if [ "$COMP_CWORD" -ge 2 ] && [ "${COMP_WORDS[1]}" = install ]; then
        COMPREPLY=( $(compgen -W '--print' -- "$cur") )
        return 0
    fi

    case "$prev" in
        --root)
            # Comma-separated directory list: complete the segment being typed.
            local head= tail=$cur
            case "$cur" in
                *,*) head=${cur%,*},; tail=${cur##*,} ;;
            esac
            local d
            while IFS= read -r d; do
                COMPREPLY+=( "$head$d" )
            done < <(compgen -d -- "$tail")
            return 0
            ;;
        --spill-dir)
            COMPREPLY=( $(compgen -d -- "$cur") )
            return 0
            ;;
        --deny-columns)
            return 0
            ;;
        -o|--output|--audit|--schema|-s)
            _csvql_files "$cur"
            return 0
            ;;
        -d|--delimiter|--threads|--max-join-rows)
            return 0
            ;;
    esac

    if [[ $cur == -* ]]; then
        COMPREPLY=( $(compgen -W '-h --help -v --version --no-header --no-input-header -o --output -d --delimiter --json --jsonl --table --no-table --markdown --wrap --threads --strict --schema --mcp --root --audit --spill-dir --deny-columns --max-join-rows' -- "$cur") )
        return 0
    fi

    if [ "$COMP_CWORD" -eq 1 ]; then
        COMPREPLY=( $(compgen -W 'install' -- "$cur") )
    fi
    _csvql_files "$cur"
    return 0
}

# Append file completions one per line so names with spaces or glob
# characters stay a single entry (an unquoted $(compgen ...) would split them).
_csvql_files() {
    local f
    while IFS= read -r f; do
        COMPREPLY+=( "$f" )
    done < <(compgen -f -- "$1")
}

complete -o filenames -F _csvql csvql
