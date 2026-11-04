#!/usr/bin/env python3
"""Actual browser, dropped SQL replies and Coordinator SIGKILL/restart."""
from durable_controls_browser import main
if __name__=='__main__':main('sql-journal.spec.ts','LUME_SQL_JOURNAL_BROWSER')
