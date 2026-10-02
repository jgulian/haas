// Runs before every exec script. Everything that would read the host's clock reads the time of
// the step being applied instead, and `Math.random` a PRNG seeded from the cell's logged seed,
// so a replay sees what the original run saw: `Date`, `Intl.DateTimeFormat` given no date
// (which ECMA-402 dates with the intrinsic `Date.now`, not the global), and `Temporal.Now`.
// `WeakRef` and `FinalizationRegistry` expose garbage-collection timing, so they are gone. The
// replacements hold on to the intrinsics they call, so a script that replaces `Reflect`,
// `Function.prototype.call` or a prototype method can't reach the host clock through them.
(() => {
  const clock = globalThis.__haasNow;
  const words = globalThis.__haasSeed();
  delete globalThis.__haasNow;
  delete globalThis.__haasSeed;
  delete globalThis.WeakRef;
  delete globalThis.FinalizationRegistry;

  const apply = Reflect.apply;
  const construct = Reflect.construct;
  const defineProperty = Object.defineProperty;
  const getOwnPropertyDescriptor = Object.getOwnPropertyDescriptor;
  const method = (value) => ({
    value,
    writable: true,
    enumerable: false,
    configurable: true,
  });

  // sfc32.
  let [a, b, c, d] = words;
  const random = function random() {
    a >>>= 0;
    b >>>= 0;
    c >>>= 0;
    d >>>= 0;
    let t = (a + b) | 0;
    a = b ^ (b >>> 9);
    b = (c + (c << 3)) | 0;
    c = (c << 21) | (c >>> 11);
    d = (d + 1) | 0;
    t = (t + d) | 0;
    c = (c + t) | 0;
    return (t >>> 0) / 4294967296;
  };
  defineProperty(Math, "random", method(random));

  const NativeDate = Date;
  const dateToString = NativeDate.prototype.toString;
  const LoggedDate = function Date(...args) {
    if (new.target === undefined) {
      return apply(dateToString, new NativeDate(clock()), []);
    }
    return construct(
      NativeDate,
      args.length === 0 ? [clock()] : args,
      new.target,
    );
  };
  defineProperty(LoggedDate, "length", { value: 7 });
  defineProperty(LoggedDate, "prototype", {
    value: NativeDate.prototype,
    writable: false,
  });
  defineProperty(NativeDate.prototype, "constructor", method(LoggedDate));
  defineProperty(LoggedDate, "now", method({ now() {
    return clock();
  } }.now));
  defineProperty(LoggedDate, "parse", method(NativeDate.parse));
  defineProperty(LoggedDate, "UTC", method(NativeDate.UTC));
  defineProperty(globalThis, "Date", method(LoggedDate));

  // `format` is a getter for a function bound to its formatter, the same one each time.
  const dateTimeFormat = Intl.DateTimeFormat.prototype;
  const nativeFormat = getOwnPropertyDescriptor(dateTimeFormat, "format").get;
  const nativeFormatToParts = dateTimeFormat.formatToParts;
  const weakGet = WeakMap.prototype.get;
  const weakSet = WeakMap.prototype.set;
  const formats = new WeakMap();
  const loggedFormat = getOwnPropertyDescriptor({
    get format() {
      const bound = apply(nativeFormat, this, []);
      let format = apply(weakGet, formats, [bound]);
      if (format === undefined) {
        format = [(date) => bound(date === undefined ? clock() : date)][0];
        apply(weakSet, formats, [bound, format]);
      }
      return format;
    },
  }, "format").get;
  defineProperty(dateTimeFormat, "format", {
    get: loggedFormat,
    enumerable: false,
    configurable: true,
  });
  defineProperty(dateTimeFormat, "formatToParts", method({
    formatToParts(date) {
      return apply(nativeFormatToParts, this, [date === undefined ? clock() : date]);
    },
  }.formatToParts));

  // `Temporal.Now` reads the host clock; its time zone is the host's, like `Date`'s.
  const now = Temporal.Now;
  const Instant = Temporal.Instant;
  const fromEpochMilliseconds = Instant.fromEpochMilliseconds;
  const toZonedDateTimeISO = Instant.prototype.toZonedDateTimeISO;
  const zonedDateTime = Temporal.ZonedDateTime.prototype;
  const toPlainDateTime = zonedDateTime.toPlainDateTime;
  const toPlainDate = zonedDateTime.toPlainDate;
  const toPlainTime = zonedDateTime.toPlainTime;
  const timeZoneId = now.timeZoneId;
  const instant = () => apply(fromEpochMilliseconds, Instant, [clock()]);
  const zoned = (timeZone) => apply(toZonedDateTimeISO, instant(), [
    timeZone === undefined ? apply(timeZoneId, now, []) : timeZone,
  ]);
  const loggedNow = {
    instant() {
      return instant();
    },
    zonedDateTimeISO(timeZone = undefined) {
      return zoned(timeZone);
    },
    plainDateTimeISO(timeZone = undefined) {
      return apply(toPlainDateTime, zoned(timeZone), []);
    },
    plainDateISO(timeZone = undefined) {
      return apply(toPlainDate, zoned(timeZone), []);
    },
    plainTimeISO(timeZone = undefined) {
      return apply(toPlainTime, zoned(timeZone), []);
    },
  };
  for (const name of Object.keys(loggedNow)) {
    defineProperty(now, name, method(loggedNow[name]));
  }
})();
