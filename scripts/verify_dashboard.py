"""Быстрая проверка созданного автономного HTML в браузере (необязательная зависимость — Playwright)."""
import argparse
from pathlib import Path
import json
import re
from playwright.sync_api import sync_playwright

def norm(v):
    return int(re.sub(r"\D","",v))

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--html",type=Path,default=Path("reports/team/dashboard.html"))
    parser.add_argument("--output",type=Path,default=Path("reports/team/dashboard_validation.json"))
    parser.add_argument("--browser-config",type=Path,help="Необязательный JSON {path,args} с настройками установленного Chromium без интерфейса")
    parser.add_argument("--screenshots",type=Path)
    a=parser.parse_args()
    launch={"headless":True}
    if a.browser_config:
        config=json.loads(a.browser_config.read_text()); launch["executable_path"]=config["path"]; launch["args"]=config.get("args",[])
    file=a.html.resolve(); errors=[]; observed={}
    with sync_playwright() as p:
        browser=p.chromium.launch(**launch)
        page=browser.new_page(viewport={"width":1440,"height":1120},device_scale_factor=1)
        page.on("pageerror",lambda error:errors.append(str(error)))
        page.goto(file.as_uri())
        page.wait_for_selector("#totals .metric",timeout=10000)
        default=norm(page.locator("#filtered .metric strong").first.inner_text())
        assert default==15488,default
        if a.screenshots:
            a.screenshots.mkdir(exist_ok=True,parents=True)
            page.screenshot(path=str(a.screenshots/"dashboard_top.png"))
        page.select_option("#region","Central")
        filtered=norm(page.locator("#filtered .metric strong").first.inner_text())
        assert 0<filtered<default,filtered
        page.select_option("#tech","5G")
        both=norm(page.locator("#filtered .metric strong").first.inner_text())
        assert 0<both<filtered,both
        if a.screenshots: page.screenshot(path=str(a.screenshots/"dashboard_filtered.png"))
        page.fill("#start","2025-01-31");page.fill("#end","2025-01-31")
        one_day=norm(page.locator("#filtered .metric strong").first.inner_text())
        assert 0<one_day<both,one_day
        page.click("#reset")
        assert norm(page.locator("#filtered .metric strong").first.inner_text())==default
        assert page.locator("#q_table tr").count()==21
        assert page.locator("#dq_table tr").count()==15
        assert page.locator("#dq_table .pass").count()==15
        page.evaluate("document.getElementById('quality_section').scrollIntoView({block:'start'})")
        if a.screenshots: page.screenshot(path=str(a.screenshots/"dashboard_dq.png"))
        page.locator("#q_table details summary").first.click()
        assert page.locator("#q_table details").first.get_attribute("open") is not None
        page.set_viewport_size({"width":390,"height":844})
        page.evaluate("window.scrollTo(0,0)")
        assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth+1")
        if a.screenshots: page.screenshot(path=str(a.screenshots/"dashboard_mobile.png"))
        observed={"passed":not errors,"default_kpi":default,"central_kpi":filtered,"central_5g_kpi":both,
                  "central_5g_2025_01_31":one_day,"dq_rows":15,"quarantine_rows":21,
                  "filters_reset":True,"mobile_no_horizontal_overflow":True,"page_errors":errors}
        browser.close()
    a.output.write_text(json.dumps(observed,ensure_ascii=False,indent=2)+"\n")
    print(observed)
    assert not errors,errors

if __name__=="__main__": main()
