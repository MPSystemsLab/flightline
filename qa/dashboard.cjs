const { chromium } = require("playwright"),
  assert = require("node:assert/strict"),
  fs = require("node:fs");
(async () => {
  const browser = await chromium.launch({
    channel: process.env.FLIGHTLINE_BROWSER || "msedge",
    headless: true,
  });
  try {
    const p = await browser.newPage({
        viewport: { width: 1440, height: 932 },
        acceptDownloads: true,
      }),
      errors = [];
    const click = async (s) => p.locator(s).first().click(),
      txt = async (s) => p.locator(s).first().innerText(),
      wait = (s, t) =>
        p.waitForFunction(([s, t]) => document.querySelector(s)?.textContent.includes(t), [s, t]);
    const snap = async (name) => {
      if (!process.env.FLIGHTLINE_PREVIEWS) return;
      await p.mouse.move(0, 0);
      await p.waitForTimeout(150);
      await p.screenshot({
        path: require("node:path").join(process.env.FLIGHTLINE_PREVIEWS, name + ".png"),
        fullPage: true,
      });
    };
    const width = async (w) => {
      await p.setViewportSize({ width: w, height: 852 });
      assert(await p.evaluate(() => document.documentElement.scrollWidth <= innerWidth), String(w));
    };
    p.setDefaultTimeout(5000);
    p.on("pageerror", (e) => {
      errors.push(e.message);
      console.log("error", e.message);
    });
    await p.goto("http://127.0.0.1:8772/");
    await wait("#detail", "ENG-007");

    const download = async (selector) => {
      const [dl] = await Promise.all([p.waitForEvent("download"), click(selector)]);
      return fs.readFileSync(await dl.path(), "utf8");
    };
    const choose = async (name) => {
      await click("#choose");
      await click('[data-name="' + name + '"]');
      await wait("#current", { toy: "Toy batch", fleet: "Fleet sample", fd001: "FD001" }[name]);
    };
    const close = () => p.keyboard.press("Escape");
    const expectText = async (s, t) =>
      assert((await txt(s)).includes(t), s + " should include " + t + " got " + (await txt(s)));
    const contains = async (selector) =>
      assert(
        await p.evaluate(
          (sel) =>
            !Array.from(document.querySelectorAll(sel)).some(
              (el) => el.clientWidth > 0 && el.scrollWidth > el.clientWidth + 1,
            ),
          selector,
        ),
        "Overflow " + selector + " @" + p.viewportSize().width,
      );
    await snap("dashboard");
    await click("#compare");
    await snap("compare");
    await expectText("#body", "25 more");
    await close();
    await click("#evidence");
    const saved = JSON.parse(await download("#saveEvidence"));
    assert.equal(saved.engine.received, 0);
    await close();
    await click("#mark");
    await expectText("#progress", "1 of 4");
    await expectText("#summary", "25 rows withheld");
    await p.reload();
    await wait("#progress", "1 of 4");
    await click("#filter");
    await p.check("#pending");
    await close();
    await expectText("#range", "3 engines");
    await click("#mark");
    await expectText("#range", "2 engines");
    await click("#filter");
    await click("#clearFilter");
    await expectText("#progress", "2 of 4");
    await click("#download");
    const report = JSON.parse(await download("#report"));
    assert.deepEqual(report.reviewed_holds, ["fleet-7", "fleet-9"]);
    assert.equal(report.incoming.held_engines, 4);
    await click("#mark");
    await expectText("#progress", "1 of 4");
    await click("#newer");
    await expectText("#detail", "ENG-009");
    await click("#mark");
    await expectText("#progress", "0 of 4");
    await click("#newer");
    await click("#evidence");
    await expectText("#body", "on lines");
    await close();
    await click("#paired");
    await click("#switch");
    await expectText("#detail", "ENG-003");
    await expectText("#detail", "Complete history");
    await click("#paired");
    await click("#switch");
    await expectText("#detail", "ENG-003");
    await expectText("#detail", "Duplicate cycle");
    await click('[data-kind="accepted"]');
    await click("#next");
    await click("#paired");
    await click("#switch");
    await click("#paired");
    await click("#switch");
    await expectText("#detail", "Accepted");
    await p.keyboard.press("/");
    assert(await p.locator("#search").evaluate((el) => el === document.activeElement));
    await p.fill("#search", "no matches");
    await click("#clearAll");
    await expectText("#range", "12 engines");
    await choose("fd001");
    await expectText("#summary", "33,283");
    await snap("fd001");
    await click("#filter");
    await p.selectOption("#split", "test");
    await close();
    await expectText("#range", "2 engines");
    await click('[data-kind="all"]');
    await expectText("#range", "100 engines");
    await click("#download");
    const csv = await download("#csv");
    assert.equal(csv.trim().split("\n").length, 101);
    assert(!csv.includes(",train,"));
    await click("#next");
    await expectText("#range", "8–14");
    await p.fill("#search", "test-003");
    await expectText("#detail", "Line 85");
    await click("#paired");
    await click("#switch");
    await expectText("#detail", "TEST-003");
    await expectText("#detail", "Complete history");
    await choose("toy");
    await expectText("#summary", "2");
    await expectText("#detail", "ENG-005");
    await choose("fleet");
    await click('[data-page="lab"]');
    if (process.argv.includes("--live")) {
      await click("#verify");
      await wait("#sessions", "Running");
      await p.waitForFunction(
        () => document.querySelector("#sessions .resultLine .badge")?.textContent === "Verified",
        null,
        { timeout: 900000 },
      );
      const replay = JSON.parse(await download("[data-job]"));
      assert.equal(replay.proof.distinct, 78);
      await snap("verified");
    }
    await click("#back");
    for (const w of [
      320, 360, 390, 411, 520, 625, 650, 780, 820, 980, 1040, 1041, 1110, 1190, 1280, 1440,
    ]) {
      await width(w);
      await contains("button,.title,.heading,.bar,.queue-head,.detail,.metric,.filters,.row");
      await click("#choose");
      await width(w);
      await close();
      await click("#compare");
      await contains("#modal,.compare,.modalBtns");
      await close();
      if (w === 390) {
        await snap("phone");
        await click('[data-key="fleet-3"]');
        await expectText("#detail", "Duplicate cycle");
        assert(
          await p.locator("#detail").evaluate((el) => el.getBoundingClientRect().top < innerHeight),
        );
        await click("#evidence");
        await contains("#modal,.compare,.modalBtns");
        await close();
        await click("#up");
        await click('[data-key="fleet-7"]');
        await click("#up");
      }
    }
    await click("#guide");
    await close();
    await click("#filter");
    await p.selectOption("#issue", "invalid_row");
    await close();
    await expectText("#detail", "ENG-012");
    await click("#download");
    const only = await download("#csv");
    assert.equal(only.trim().split("\n").length, 2);
    console.log("Review, exports, live proof, retained selection, filters and layouts passed.");
    assert.deepEqual(errors, []);
    console.log("PASS");
  } finally {
    await browser.close();
  }
})().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
