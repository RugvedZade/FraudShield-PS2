"""Exercise the deployed UI using local Edge. Writes screenshots and verified observations."""
import argparse
import json
import time
from pathlib import Path

from playwright.sync_api import expect, sync_playwright


def verify(base, output):
    output.mkdir(parents=True,exist_ok=True)
    with sync_playwright() as p:
        browser=p.chromium.launch(channel="msedge",headless=True)
        page=browser.new_page(viewport={"width":1360,"height":900})
        page.set_default_timeout(60000)
        errors=[]
        page.on("pageerror",lambda e:errors.append(str(e)))
        page.goto(base+"/analyst",wait_until="domcontentloaded")
        expect(page.get_by_text("Live",exact=True)).to_be_visible(timeout=90000)
        expect(page.locator("tbody tr").first).to_be_visible()
        page.screenshot(path=str(output/"analyst.png"))
        page.get_by_role("link",name="Customer payment").click()
        page.get_by_role("spinbutton").fill("1350.75")
        with page.expect_response(lambda r:r.url.endswith("/api/payment") and r.request.method=="POST") as reply:
            page.get_by_role("button",name="Submit payment").click()
        submission=reply.value.json()
        assert reply.value.status==202 and "txn_id" in submission,submission
        expect(page.locator(".badge").first).to_be_visible(timeout=180000)
        page.screenshot(path=str(output/"customer-payment.png"))
        decision=page.locator(".badge").first.inner_text()
        assert decision in ("APPROVE","HOLD","BLOCK")
        page.get_by_role("link",name="Analyst console").click()
        page.get_by_label("Search transactions").fill(submission["txn_id"])
        page.get_by_role("button",name="Inspect "+submission["txn_id"]).click()
        with page.expect_response(lambda r:r.url.endswith("/api/feedback") and r.request.method=="POST") as reply:
            page.get_by_role("button",name="False alarm").click()
        assert reply.value.status==201
        feedback=reply.value.json()
        expect(page.get_by_text("Feedback recorded")).to_be_visible()
        page.get_by_role("button",name="Close",exact=True).click()
        page.get_by_label("Search transactions").fill("")
        with page.expect_response(lambda r:r.url.endswith("/api/simulate/mule-ring")) as ring:
            page.get_by_role("button",name="Run mule-ring demo").click()
        scenario=ring.value.json()
        assert len(set(scenario["txn_ids"]))==15 and len(scenario["receipts"])==15
        page.get_by_label("Search transactions").fill("mule-"+scenario["scenario_id"])
        expect(page.locator("tbody tr")).to_have_count(15,timeout=180000)
        page.get_by_role("button",name="Zoom in").click()
        page.locator("canvas").scroll_into_view_if_needed()
        page.screenshot(path=str(output/"mule-network.png"))
        state=page.request.get(base+"/api/network").json()
        assert scenario["payer_vpa"] in state["suspicious"]
        page.set_viewport_size({"width":390,"height":844})
        page.goto(base+"/payment")
        expect(page.get_by_role("heading",name="Payment decision")).to_be_visible()
        overflow=page.evaluate("document.documentElement.scrollWidth > innerWidth")
        assert not overflow and not errors,(overflow,errors)
        report={"payment":submission,"decision":decision,"feedback":feedback,"scenario":scenario,
                "graph_nodes":len(state["nodes"]),"graph_edges":len(state["edges"]),"suspicious":state["suspicious"],
                "mobile_overflow":overflow,"browser_errors":errors}
        (output/"browser.json").write_text(json.dumps(report,indent=2))
        print(json.dumps(report))
        browser.close()


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--base",default="http://127.0.0.1:5173")
    parser.add_argument("--output",type=Path,default=Path("reports/proof/frontend"))
    args=parser.parse_args()
    verify(args.base,args.output)
