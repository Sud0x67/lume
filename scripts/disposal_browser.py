#!/usr/bin/env python3
"""Actual Console disposal, stable receipts and both Coordinator lifecycles."""
from durable_controls_browser import main
if __name__=='__main__':
    main('disposal.spec.ts','LUME_DISPOSAL_BROWSER')
    main('disposal.spec.ts','LUME_DISPOSAL_NON_DURABLE_BROWSER',durable=False)
