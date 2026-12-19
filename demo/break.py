"""Plant breakage 1 or 2 in bottle.py (run in the demo repo): the kind of slip a tidy-up commit makes."""
import sys

BREAKS = {
    # a query parameter without "=" (/serviceability?pincode=400001&cod) now crashes
    "1": ("        value = urlunquote(nv[1].replace('+', ' '), encoding) if len(nv) > 1 else ''\n",
          "        value = urlunquote(nv[1].replace('+', ' '), encoding)\n"),
    # an unreadable date header (If-Modified-Since: yesterday on /ratecard) now crashes
    "2": ("        return calendar.timegm(ts[:8] + (0, )) - (ts[9] or 0)\n    except (ValueError, OverflowError, TypeError):",
          "        return calendar.timegm(ts[:8] + (0, )) - (ts[9] or 0)\n    except (ValueError, OverflowError):"),
}
old, new = BREAKS[sys.argv[1]]
src = open("bottle.py", newline="").read()
assert src.count(old) == 1, "breakage target not found exactly once: is the repo at the demo-base tag?"
open("bottle.py", "w", newline="").write(src.replace(old, new))
print("planted breakage", sys.argv[1])
