/**
 * @license
 * Copyright 2019 Google LLC
 * SPDX-License-Identifier: BSD-3-Clause
 */
const kt = globalThis, Gt = kt.ShadowRoot && (kt.ShadyCSS === void 0 || kt.ShadyCSS.nativeShadow) && "adoptedStyleSheets" in Document.prototype && "replace" in CSSStyleSheet.prototype, Vt = Symbol(), Jt = /* @__PURE__ */ new WeakMap();
let ye = class {
  constructor(t, e, o) {
    if (this._$cssResult$ = !0, o !== Vt) throw Error("CSSResult is not constructable. Use `unsafeCSS` or `css` instead.");
    this.cssText = t, this.t = e;
  }
  get styleSheet() {
    let t = this.o;
    const e = this.t;
    if (Gt && t === void 0) {
      const o = e !== void 0 && e.length === 1;
      o && (t = Jt.get(e)), t === void 0 && ((this.o = t = new CSSStyleSheet()).replaceSync(this.cssText), o && Jt.set(e, t));
    }
    return t;
  }
  toString() {
    return this.cssText;
  }
};
const Te = (n) => new ye(typeof n == "string" ? n : n + "", void 0, Vt), At = (n, ...t) => {
  const e = n.length === 1 ? n[0] : t.reduce((o, r, s) => o + ((i) => {
    if (i._$cssResult$ === !0) return i.cssText;
    if (typeof i == "number") return i;
    throw Error("Value passed to 'css' function must be a 'css' function result: " + i + ". Use 'unsafeCSS' to pass non-literal values, but take care to ensure page security.");
  })(r) + n[s + 1], n[0]);
  return new ye(e, n, Vt);
}, Se = (n, t) => {
  if (Gt) n.adoptedStyleSheets = t.map((e) => e instanceof CSSStyleSheet ? e : e.styleSheet);
  else for (const e of t) {
    const o = document.createElement("style"), r = kt.litNonce;
    r !== void 0 && o.setAttribute("nonce", r), o.textContent = e.cssText, n.appendChild(o);
  }
}, Qt = Gt ? (n) => n : (n) => n instanceof CSSStyleSheet ? ((t) => {
  let e = "";
  for (const o of t.cssRules) e += o.cssText;
  return Te(e);
})(n) : n;
/**
 * @license
 * Copyright 2017 Google LLC
 * SPDX-License-Identifier: BSD-3-Clause
 */
const { is: ke, defineProperty: Ce, getOwnPropertyDescriptor: Ee, getOwnPropertyNames: Me, getOwnPropertySymbols: Pe, getPrototypeOf: Ae } = Object, Ht = globalThis, te = Ht.trustedTypes, He = te ? te.emptyScript : "", Ne = Ht.reactiveElementPolyfillSupport, gt = (n, t) => n, Ct = { toAttribute(n, t) {
  switch (t) {
    case Boolean:
      n = n ? He : null;
      break;
    case Object:
    case Array:
      n = n == null ? n : JSON.stringify(n);
  }
  return n;
}, fromAttribute(n, t) {
  let e = n;
  switch (t) {
    case Boolean:
      e = n !== null;
      break;
    case Number:
      e = n === null ? null : Number(n);
      break;
    case Object:
    case Array:
      try {
        e = JSON.parse(n);
      } catch {
        e = null;
      }
  }
  return e;
} }, Wt = (n, t) => !ke(n, t), ee = { attribute: !0, type: String, converter: Ct, reflect: !1, useDefault: !1, hasChanged: Wt };
Symbol.metadata ??= Symbol("metadata"), Ht.litPropertyMetadata ??= /* @__PURE__ */ new WeakMap();
let lt = class extends HTMLElement {
  static addInitializer(t) {
    this._$Ei(), (this.l ??= []).push(t);
  }
  static get observedAttributes() {
    return this.finalize(), this._$Eh && [...this._$Eh.keys()];
  }
  static createProperty(t, e = ee) {
    if (e.state && (e.attribute = !1), this._$Ei(), this.prototype.hasOwnProperty(t) && ((e = Object.create(e)).wrapped = !0), this.elementProperties.set(t, e), !e.noAccessor) {
      const o = Symbol(), r = this.getPropertyDescriptor(t, o, e);
      r !== void 0 && Ce(this.prototype, t, r);
    }
  }
  static getPropertyDescriptor(t, e, o) {
    const { get: r, set: s } = Ee(this.prototype, t) ?? { get() {
      return this[e];
    }, set(i) {
      this[e] = i;
    } };
    return { get: r, set(i) {
      const a = r?.call(this);
      s?.call(this, i), this.requestUpdate(t, a, o);
    }, configurable: !0, enumerable: !0 };
  }
  static getPropertyOptions(t) {
    return this.elementProperties.get(t) ?? ee;
  }
  static _$Ei() {
    if (this.hasOwnProperty(gt("elementProperties"))) return;
    const t = Ae(this);
    t.finalize(), t.l !== void 0 && (this.l = [...t.l]), this.elementProperties = new Map(t.elementProperties);
  }
  static finalize() {
    if (this.hasOwnProperty(gt("finalized"))) return;
    if (this.finalized = !0, this._$Ei(), this.hasOwnProperty(gt("properties"))) {
      const e = this.properties, o = [...Me(e), ...Pe(e)];
      for (const r of o) this.createProperty(r, e[r]);
    }
    const t = this[Symbol.metadata];
    if (t !== null) {
      const e = litPropertyMetadata.get(t);
      if (e !== void 0) for (const [o, r] of e) this.elementProperties.set(o, r);
    }
    this._$Eh = /* @__PURE__ */ new Map();
    for (const [e, o] of this.elementProperties) {
      const r = this._$Eu(e, o);
      r !== void 0 && this._$Eh.set(r, e);
    }
    this.elementStyles = this.finalizeStyles(this.styles);
  }
  static finalizeStyles(t) {
    const e = [];
    if (Array.isArray(t)) {
      const o = new Set(t.flat(1 / 0).reverse());
      for (const r of o) e.unshift(Qt(r));
    } else t !== void 0 && e.push(Qt(t));
    return e;
  }
  static _$Eu(t, e) {
    const o = e.attribute;
    return o === !1 ? void 0 : typeof o == "string" ? o : typeof t == "string" ? t.toLowerCase() : void 0;
  }
  constructor() {
    super(), this._$Ep = void 0, this.isUpdatePending = !1, this.hasUpdated = !1, this._$Em = null, this._$Ev();
  }
  _$Ev() {
    this._$ES = new Promise((t) => this.enableUpdating = t), this._$AL = /* @__PURE__ */ new Map(), this._$E_(), this.requestUpdate(), this.constructor.l?.forEach((t) => t(this));
  }
  addController(t) {
    (this._$EO ??= /* @__PURE__ */ new Set()).add(t), this.renderRoot !== void 0 && this.isConnected && t.hostConnected?.();
  }
  removeController(t) {
    this._$EO?.delete(t);
  }
  _$E_() {
    const t = /* @__PURE__ */ new Map(), e = this.constructor.elementProperties;
    for (const o of e.keys()) this.hasOwnProperty(o) && (t.set(o, this[o]), delete this[o]);
    t.size > 0 && (this._$Ep = t);
  }
  createRenderRoot() {
    const t = this.shadowRoot ?? this.attachShadow(this.constructor.shadowRootOptions);
    return Se(t, this.constructor.elementStyles), t;
  }
  connectedCallback() {
    this.renderRoot ??= this.createRenderRoot(), this.enableUpdating(!0), this._$EO?.forEach((t) => t.hostConnected?.());
  }
  enableUpdating(t) {
  }
  disconnectedCallback() {
    this._$EO?.forEach((t) => t.hostDisconnected?.());
  }
  attributeChangedCallback(t, e, o) {
    this._$AK(t, o);
  }
  _$ET(t, e) {
    const o = this.constructor.elementProperties.get(t), r = this.constructor._$Eu(t, o);
    if (r !== void 0 && o.reflect === !0) {
      const s = (o.converter?.toAttribute !== void 0 ? o.converter : Ct).toAttribute(e, o.type);
      this._$Em = t, s == null ? this.removeAttribute(r) : this.setAttribute(r, s), this._$Em = null;
    }
  }
  _$AK(t, e) {
    const o = this.constructor, r = o._$Eh.get(t);
    if (r !== void 0 && this._$Em !== r) {
      const s = o.getPropertyOptions(r), i = typeof s.converter == "function" ? { fromAttribute: s.converter } : s.converter?.fromAttribute !== void 0 ? s.converter : Ct;
      this._$Em = r;
      const a = i.fromAttribute(e, s.type);
      this[r] = a ?? this._$Ej?.get(r) ?? a, this._$Em = null;
    }
  }
  requestUpdate(t, e, o, r = !1, s) {
    if (t !== void 0) {
      const i = this.constructor;
      if (r === !1 && (s = this[t]), o ??= i.getPropertyOptions(t), !((o.hasChanged ?? Wt)(s, e) || o.useDefault && o.reflect && s === this._$Ej?.get(t) && !this.hasAttribute(i._$Eu(t, o)))) return;
      this.C(t, e, o);
    }
    this.isUpdatePending === !1 && (this._$ES = this._$EP());
  }
  C(t, e, { useDefault: o, reflect: r, wrapped: s }, i) {
    o && !(this._$Ej ??= /* @__PURE__ */ new Map()).has(t) && (this._$Ej.set(t, i ?? e ?? this[t]), s !== !0 || i !== void 0) || (this._$AL.has(t) || (this.hasUpdated || o || (e = void 0), this._$AL.set(t, e)), r === !0 && this._$Em !== t && (this._$Eq ??= /* @__PURE__ */ new Set()).add(t));
  }
  async _$EP() {
    this.isUpdatePending = !0;
    try {
      await this._$ES;
    } catch (e) {
      Promise.reject(e);
    }
    const t = this.scheduleUpdate();
    return t != null && await t, !this.isUpdatePending;
  }
  scheduleUpdate() {
    return this.performUpdate();
  }
  performUpdate() {
    if (!this.isUpdatePending) return;
    if (!this.hasUpdated) {
      if (this.renderRoot ??= this.createRenderRoot(), this._$Ep) {
        for (const [r, s] of this._$Ep) this[r] = s;
        this._$Ep = void 0;
      }
      const o = this.constructor.elementProperties;
      if (o.size > 0) for (const [r, s] of o) {
        const { wrapped: i } = s, a = this[r];
        i !== !0 || this._$AL.has(r) || a === void 0 || this.C(r, void 0, s, a);
      }
    }
    let t = !1;
    const e = this._$AL;
    try {
      t = this.shouldUpdate(e), t ? (this.willUpdate(e), this._$EO?.forEach((o) => o.hostUpdate?.()), this.update(e)) : this._$EM();
    } catch (o) {
      throw t = !1, this._$EM(), o;
    }
    t && this._$AE(e);
  }
  willUpdate(t) {
  }
  _$AE(t) {
    this._$EO?.forEach((e) => e.hostUpdated?.()), this.hasUpdated || (this.hasUpdated = !0, this.firstUpdated(t)), this.updated(t);
  }
  _$EM() {
    this._$AL = /* @__PURE__ */ new Map(), this.isUpdatePending = !1;
  }
  get updateComplete() {
    return this.getUpdateComplete();
  }
  getUpdateComplete() {
    return this._$ES;
  }
  shouldUpdate(t) {
    return !0;
  }
  update(t) {
    this._$Eq &&= this._$Eq.forEach((e) => this._$ET(e, this[e])), this._$EM();
  }
  updated(t) {
  }
  firstUpdated(t) {
  }
};
lt.elementStyles = [], lt.shadowRootOptions = { mode: "open" }, lt[gt("elementProperties")] = /* @__PURE__ */ new Map(), lt[gt("finalized")] = /* @__PURE__ */ new Map(), Ne?.({ ReactiveElement: lt }), (Ht.reactiveElementVersions ??= []).push("2.1.2");
/**
 * @license
 * Copyright 2017 Google LLC
 * SPDX-License-Identifier: BSD-3-Clause
 */
const Ut = globalThis, oe = (n) => n, Et = Ut.trustedTypes, re = Et ? Et.createPolicy("lit-html", { createHTML: (n) => n }) : void 0, pe = "$lit$", Q = `lit$${Math.random().toFixed(9).slice(2)}$`, _e = "?" + Q, Be = `<${_e}>`, st = document, mt = () => st.createComment(""), vt = (n) => n === null || typeof n != "object" && typeof n != "function", It = Array.isArray, Oe = (n) => It(n) || typeof n?.[Symbol.iterator] == "function", Dt = `[ 	
\f\r]`, ft = /<(?:(!--|\/[^a-zA-Z])|(\/?[a-zA-Z][^>\s]*)|(\/?$))/g, ie = /-->/g, se = />/g, ot = RegExp(`>|${Dt}(?:([^\\s"'>=/]+)(${Dt}*=${Dt}*(?:[^ 	
\f\r"'\`<>=]|("|')|))|$)`, "g"), ne = /'/g, ae = /"/g, ue = /^(?:script|style|textarea|title)$/i, fe = (n) => (t, ...e) => ({ _$litType$: n, strings: t, values: e }), z = fe(1), p = fe(2), ct = Symbol.for("lit-noChange"), v = Symbol.for("lit-nothing"), le = /* @__PURE__ */ new WeakMap(), it = st.createTreeWalker(st, 129);
function ge(n, t) {
  if (!It(n) || !n.hasOwnProperty("raw")) throw Error("invalid template strings array");
  return re !== void 0 ? re.createHTML(t) : t;
}
const De = (n, t) => {
  const e = n.length - 1, o = [];
  let r, s = t === 2 ? "<svg>" : t === 3 ? "<math>" : "", i = ft;
  for (let a = 0; a < e; a++) {
    const l = n[a];
    let c, d, h = -1, y = 0;
    for (; y < l.length && (i.lastIndex = y, d = i.exec(l), d !== null); ) y = i.lastIndex, i === ft ? d[1] === "!--" ? i = ie : d[1] !== void 0 ? i = se : d[2] !== void 0 ? (ue.test(d[2]) && (r = RegExp("</" + d[2], "g")), i = ot) : d[3] !== void 0 && (i = ot) : i === ot ? d[0] === ">" ? (i = r ?? ft, h = -1) : d[1] === void 0 ? h = -2 : (h = i.lastIndex - d[2].length, c = d[1], i = d[3] === void 0 ? ot : d[3] === '"' ? ae : ne) : i === ae || i === ne ? i = ot : i === ie || i === se ? i = ft : (i = ot, r = void 0);
    const u = i === ot && n[a + 1].startsWith("/>") ? " " : "";
    s += i === ft ? l + Be : h >= 0 ? (o.push(c), l.slice(0, h) + pe + l.slice(h) + Q + u) : l + Q + (h === -2 ? a : u);
  }
  return [ge(n, s + (n[e] || "<?>") + (t === 2 ? "</svg>" : t === 3 ? "</math>" : "")), o];
};
class bt {
  constructor({ strings: t, _$litType$: e }, o) {
    let r;
    this.parts = [];
    let s = 0, i = 0;
    const a = t.length - 1, l = this.parts, [c, d] = De(t, e);
    if (this.el = bt.createElement(c, o), it.currentNode = this.el.content, e === 2 || e === 3) {
      const h = this.el.content.firstChild;
      h.replaceWith(...h.childNodes);
    }
    for (; (r = it.nextNode()) !== null && l.length < a; ) {
      if (r.nodeType === 1) {
        if (r.hasAttributes()) for (const h of r.getAttributeNames()) if (h.endsWith(pe)) {
          const y = d[i++], u = r.getAttribute(h).split(Q), g = /([.?@])?(.*)/.exec(y);
          l.push({ type: 1, index: s, name: g[2], strings: u, ctor: g[1] === "." ? Re : g[1] === "?" ? Fe : g[1] === "@" ? Le : Nt }), r.removeAttribute(h);
        } else h.startsWith(Q) && (l.push({ type: 6, index: s }), r.removeAttribute(h));
        if (ue.test(r.tagName)) {
          const h = r.textContent.split(Q), y = h.length - 1;
          if (y > 0) {
            r.textContent = Et ? Et.emptyScript : "";
            for (let u = 0; u < y; u++) r.append(h[u], mt()), it.nextNode(), l.push({ type: 2, index: ++s });
            r.append(h[y], mt());
          }
        }
      } else if (r.nodeType === 8) if (r.data === _e) l.push({ type: 2, index: s });
      else {
        let h = -1;
        for (; (h = r.data.indexOf(Q, h + 1)) !== -1; ) l.push({ type: 7, index: s }), h += Q.length - 1;
      }
      s++;
    }
  }
  static createElement(t, e) {
    const o = st.createElement("template");
    return o.innerHTML = t, o;
  }
}
function dt(n, t, e = n, o) {
  if (t === ct) return t;
  let r = o !== void 0 ? e._$Co?.[o] : e._$Cl;
  const s = vt(t) ? void 0 : t._$litDirective$;
  return r?.constructor !== s && (r?._$AO?.(!1), s === void 0 ? r = void 0 : (r = new s(n), r._$AT(n, e, o)), o !== void 0 ? (e._$Co ??= [])[o] = r : e._$Cl = r), r !== void 0 && (t = dt(n, r._$AS(n, t.values), r, o)), t;
}
class Ke {
  constructor(t, e) {
    this._$AV = [], this._$AN = void 0, this._$AD = t, this._$AM = e;
  }
  get parentNode() {
    return this._$AM.parentNode;
  }
  get _$AU() {
    return this._$AM._$AU;
  }
  u(t) {
    const { el: { content: e }, parts: o } = this._$AD, r = (t?.creationScope ?? st).importNode(e, !0);
    it.currentNode = r;
    let s = it.nextNode(), i = 0, a = 0, l = o[0];
    for (; l !== void 0; ) {
      if (i === l.index) {
        let c;
        l.type === 2 ? c = new $t(s, s.nextSibling, this, t) : l.type === 1 ? c = new l.ctor(s, l.name, l.strings, this, t) : l.type === 6 && (c = new Ge(s, this, t)), this._$AV.push(c), l = o[++a];
      }
      i !== l?.index && (s = it.nextNode(), i++);
    }
    return it.currentNode = st, r;
  }
  p(t) {
    let e = 0;
    for (const o of this._$AV) o !== void 0 && (o.strings !== void 0 ? (o._$AI(t, o, e), e += o.strings.length - 2) : o._$AI(t[e])), e++;
  }
}
class $t {
  get _$AU() {
    return this._$AM?._$AU ?? this._$Cv;
  }
  constructor(t, e, o, r) {
    this.type = 2, this._$AH = v, this._$AN = void 0, this._$AA = t, this._$AB = e, this._$AM = o, this.options = r, this._$Cv = r?.isConnected ?? !0;
  }
  get parentNode() {
    let t = this._$AA.parentNode;
    const e = this._$AM;
    return e !== void 0 && t?.nodeType === 11 && (t = e.parentNode), t;
  }
  get startNode() {
    return this._$AA;
  }
  get endNode() {
    return this._$AB;
  }
  _$AI(t, e = this) {
    t = dt(this, t, e), vt(t) ? t === v || t == null || t === "" ? (this._$AH !== v && this._$AR(), this._$AH = v) : t !== this._$AH && t !== ct && this._(t) : t._$litType$ !== void 0 ? this.$(t) : t.nodeType !== void 0 ? this.T(t) : Oe(t) ? this.k(t) : this._(t);
  }
  O(t) {
    return this._$AA.parentNode.insertBefore(t, this._$AB);
  }
  T(t) {
    this._$AH !== t && (this._$AR(), this._$AH = this.O(t));
  }
  _(t) {
    this._$AH !== v && vt(this._$AH) ? this._$AA.nextSibling.data = t : this.T(st.createTextNode(t)), this._$AH = t;
  }
  $(t) {
    const { values: e, _$litType$: o } = t, r = typeof o == "number" ? this._$AC(t) : (o.el === void 0 && (o.el = bt.createElement(ge(o.h, o.h[0]), this.options)), o);
    if (this._$AH?._$AD === r) this._$AH.p(e);
    else {
      const s = new Ke(r, this), i = s.u(this.options);
      s.p(e), this.T(i), this._$AH = s;
    }
  }
  _$AC(t) {
    let e = le.get(t.strings);
    return e === void 0 && le.set(t.strings, e = new bt(t)), e;
  }
  k(t) {
    It(this._$AH) || (this._$AH = [], this._$AR());
    const e = this._$AH;
    let o, r = 0;
    for (const s of t) r === e.length ? e.push(o = new $t(this.O(mt()), this.O(mt()), this, this.options)) : o = e[r], o._$AI(s), r++;
    r < e.length && (this._$AR(o && o._$AB.nextSibling, r), e.length = r);
  }
  _$AR(t = this._$AA.nextSibling, e) {
    for (this._$AP?.(!1, !0, e); t !== this._$AB; ) {
      const o = oe(t).nextSibling;
      oe(t).remove(), t = o;
    }
  }
  setConnected(t) {
    this._$AM === void 0 && (this._$Cv = t, this._$AP?.(t));
  }
}
class Nt {
  get tagName() {
    return this.element.tagName;
  }
  get _$AU() {
    return this._$AM._$AU;
  }
  constructor(t, e, o, r, s) {
    this.type = 1, this._$AH = v, this._$AN = void 0, this.element = t, this.name = e, this._$AM = r, this.options = s, o.length > 2 || o[0] !== "" || o[1] !== "" ? (this._$AH = Array(o.length - 1).fill(new String()), this.strings = o) : this._$AH = v;
  }
  _$AI(t, e = this, o, r) {
    const s = this.strings;
    let i = !1;
    if (s === void 0) t = dt(this, t, e, 0), i = !vt(t) || t !== this._$AH && t !== ct, i && (this._$AH = t);
    else {
      const a = t;
      let l, c;
      for (t = s[0], l = 0; l < s.length - 1; l++) c = dt(this, a[o + l], e, l), c === ct && (c = this._$AH[l]), i ||= !vt(c) || c !== this._$AH[l], c === v ? t = v : t !== v && (t += (c ?? "") + s[l + 1]), this._$AH[l] = c;
    }
    i && !r && this.j(t);
  }
  j(t) {
    t === v ? this.element.removeAttribute(this.name) : this.element.setAttribute(this.name, t ?? "");
  }
}
class Re extends Nt {
  constructor() {
    super(...arguments), this.type = 3;
  }
  j(t) {
    this.element[this.name] = t === v ? void 0 : t;
  }
}
class Fe extends Nt {
  constructor() {
    super(...arguments), this.type = 4;
  }
  j(t) {
    this.element.toggleAttribute(this.name, !!t && t !== v);
  }
}
class Le extends Nt {
  constructor(t, e, o, r, s) {
    super(t, e, o, r, s), this.type = 5;
  }
  _$AI(t, e = this) {
    if ((t = dt(this, t, e, 0) ?? v) === ct) return;
    const o = this._$AH, r = t === v && o !== v || t.capture !== o.capture || t.once !== o.once || t.passive !== o.passive, s = t !== v && (o === v || r);
    r && this.element.removeEventListener(this.name, this, o), s && this.element.addEventListener(this.name, this, t), this._$AH = t;
  }
  handleEvent(t) {
    typeof this._$AH == "function" ? this._$AH.call(this.options?.host ?? this.element, t) : this._$AH.handleEvent(t);
  }
}
class Ge {
  constructor(t, e, o) {
    this.element = t, this.type = 6, this._$AN = void 0, this._$AM = e, this.options = o;
  }
  get _$AU() {
    return this._$AM._$AU;
  }
  _$AI(t) {
    dt(this, t);
  }
}
const Ve = Ut.litHtmlPolyfillSupport;
Ve?.(bt, $t), (Ut.litHtmlVersions ??= []).push("3.3.2");
const We = (n, t, e) => {
  const o = e?.renderBefore ?? t;
  let r = o._$litPart$;
  if (r === void 0) {
    const s = e?.renderBefore ?? null;
    o._$litPart$ = r = new $t(t.insertBefore(mt(), s), s, void 0, e ?? {});
  }
  return r._$AI(n), r;
};
/**
 * @license
 * Copyright 2017 Google LLC
 * SPDX-License-Identifier: BSD-3-Clause
 */
const zt = globalThis;
class tt extends lt {
  constructor() {
    super(...arguments), this.renderOptions = { host: this }, this._$Do = void 0;
  }
  createRenderRoot() {
    const t = super.createRenderRoot();
    return this.renderOptions.renderBefore ??= t.firstChild, t;
  }
  update(t) {
    const e = this.render();
    this.hasUpdated || (this.renderOptions.isConnected = this.isConnected), super.update(t), this._$Do = We(e, this.renderRoot, this.renderOptions);
  }
  connectedCallback() {
    super.connectedCallback(), this._$Do?.setConnected(!0);
  }
  disconnectedCallback() {
    super.disconnectedCallback(), this._$Do?.setConnected(!1);
  }
  render() {
    return ct;
  }
}
tt._$litElement$ = !0, tt.finalized = !0, zt.litElementHydrateSupport?.({ LitElement: tt });
const Ue = zt.litElementPolyfillSupport;
Ue?.({ LitElement: tt });
(zt.litElementVersions ??= []).push("4.2.2");
/**
 * @license
 * Copyright 2017 Google LLC
 * SPDX-License-Identifier: BSD-3-Clause
 */
const Ie = { attribute: !0, type: String, converter: Ct, reflect: !1, hasChanged: Wt }, ze = (n = Ie, t, e) => {
  const { kind: o, metadata: r } = e;
  let s = globalThis.litPropertyMetadata.get(r);
  if (s === void 0 && globalThis.litPropertyMetadata.set(r, s = /* @__PURE__ */ new Map()), o === "setter" && ((n = Object.create(n)).wrapped = !0), s.set(e.name, n), o === "accessor") {
    const { name: i } = e;
    return { set(a) {
      const l = t.get.call(this);
      t.set.call(this, a), this.requestUpdate(i, l, n, !0, a);
    }, init(a) {
      return a !== void 0 && this.C(i, void 0, n, a), a;
    } };
  }
  if (o === "setter") {
    const { name: i } = e;
    return function(a) {
      const l = this[i];
      t.call(this, a), this.requestUpdate(i, l, n, !0, a);
    };
  }
  throw Error("Unsupported decorator location: " + o);
};
function w(n) {
  return (t, e) => typeof e == "object" ? ze(n, t, e) : ((o, r, s) => {
    const i = r.hasOwnProperty(s);
    return r.constructor.createProperty(s, o), i ? Object.getOwnPropertyDescriptor(r, s) : void 0;
  })(n, t, e);
}
/**
 * @license
 * Copyright 2017 Google LLC
 * SPDX-License-Identifier: BSD-3-Clause
 */
function Y(n) {
  return w({ ...n, state: !0, attribute: !1 });
}
function je(n) {
  return Object.values(n.devices || {}).filter(
    (t) => t.identifiers?.some(
      (e) => Array.isArray(e) && e[0] === "eybond_local"
    )
  ).map((t) => t.id);
}
function qe(n) {
  const t = String(n || "").toLowerCase().split(".").pop();
  if (!t) return null;
  for (const e of me)
    if (t.endsWith(`_${e}`))
      return e;
  return null;
}
function Mt(n) {
  if (!n) return "";
  const t = je(n);
  if (t.length === 0) return "";
  if (t.length === 1) return t[0];
  const e = new Set(t), o = /* @__PURE__ */ new Map();
  for (const s of Object.values(n.entities || {})) {
    const i = s.device_id;
    if (!i || !e.has(i))
      continue;
    const a = typeof s.translation_key == "string" ? s.translation_key.trim() : "";
    (me.has(a) ? a : qe(s.entity_id)) && o.set(i, (o.get(i) ?? 0) + 1);
  }
  const r = [...o.entries()].sort(
    (s, i) => i[1] - s[1] || s[0].localeCompare(i[0])
  );
  return r.length === 1 || r.length > 1 && r[0][1] > r[1][1] ? r[0][0] : "";
}
const jt = {
  battery_power: ["battery_power", "battery_average_power"],
  load_energy_today: ["estimated_load_energy_daily", "estimated_load_energy_today"],
  pv_to_home_today: [
    "estimated_pv_to_home_energy_daily",
    "estimated_pv_to_home_energy_today"
  ],
  battery_to_home_today: [
    "estimated_battery_to_home_energy_daily",
    "estimated_battery_to_home_energy_today"
  ],
  grid_to_home_today: [
    "estimated_grid_to_home_energy_daily",
    "estimated_grid_to_home_energy_today"
  ],
  battery_charge_energy_today: [
    "estimated_battery_charge_energy_daily",
    "estimated_battery_charge_energy_today"
  ],
  battery_discharge_energy_today: [
    "estimated_battery_discharge_energy_daily",
    "estimated_battery_discharge_energy_today"
  ],
  power_flow_summary: ["power_flow_summary", "power_flow"]
}, ht = {
  pv_power: "pv_power",
  pv_voltage: "pv_voltage",
  pv_current: "pv_current",
  pv_charging_power: "pv_charging_power",
  inverter_charging_power: "inverter_charging_power",
  pv_energy_today: "estimated_pv_energy_daily",
  output_power: "output_power",
  output_voltage: "output_voltage",
  load_percent: "load_percent",
  load_energy_today: "estimated_load_energy_daily",
  pv_to_home_power: "pv_to_home_power",
  pv_to_battery_power: "pv_to_battery_power",
  pv_to_grid_power: "pv_to_grid_power",
  battery_to_home_power: "battery_to_home_power",
  grid_to_home_power: "grid_to_home_power",
  grid_to_battery_power: "grid_to_battery_power",
  pv_to_home_today: "estimated_pv_to_home_energy_daily",
  battery_to_home_today: "estimated_battery_to_home_energy_daily",
  grid_to_home_today: "estimated_grid_to_home_energy_daily",
  battery_percent: "battery_percent",
  battery_voltage: "battery_voltage",
  battery_power: "battery_power",
  battery_charge_energy_today: "estimated_battery_charge_energy_daily",
  battery_discharge_energy_today: "estimated_battery_discharge_energy_daily",
  grid_power: "grid_power",
  grid_voltage: "grid_voltage",
  grid_frequency: "grid_frequency",
  grid_import_energy_today: "estimated_grid_import_energy_daily",
  grid_export_energy_today: "estimated_grid_export_energy_daily",
  operating_mode: "operating_mode",
  power_flow_summary: "power_flow_summary"
}, me = /* @__PURE__ */ new Set([
  ...Object.values(ht),
  ...Object.values(jt).flat()
]);
function Ye(n, t) {
  const e = n.filter(
    (r) => r.device_id === t && !r.disabled_by && !r.hidden_by
  ), o = {};
  for (const r of Object.keys(ht)) {
    const s = jt[r] ?? [ht[r]];
    let i = null;
    for (const a of s) {
      const l = e.find((c) => c.unique_id.endsWith(`_${a}`));
      if (l) {
        i = l.entity_id;
        break;
      }
    }
    o[r] = i;
  }
  return o;
}
function ce(n, t) {
  if (!t) return n;
  const e = { ...n };
  for (const [o, r] of Object.entries(t)) {
    if (!(o in ht) || typeof r != "string") continue;
    const s = r.trim();
    s && (e[o] = s);
  }
  return e;
}
function Ze(n, t) {
  const e = Object.values(n.entities || {}).filter((r) => r.device_id === t).map((r) => r.entity_id), o = {};
  for (const r of Object.keys(ht)) {
    const i = (jt[r] ?? [ht[r]]).map((a) => e.find((l) => l.endsWith(`_${a}`))).find((a) => !!a);
    o[r] = i ?? null;
  }
  return o;
}
function C(n, t) {
  if (!t) return null;
  const e = n.states[t];
  if (!e || e.state === "unknown" || e.state === "unavailable") return null;
  const o = Number(e.state);
  return Number.isFinite(o) ? o : null;
}
function Xe(n, t) {
  if (!t) return null;
  const e = n.states[t];
  return !e || e.state === "unknown" || e.state === "unavailable" ? null : e.state;
}
function Tt(n, t) {
  return n === null ? { value: "—", unit: t["unit.W"] } : Math.abs(n) >= 1e3 ? { value: de(n / 1e3, 2), unit: t["unit.kW"] } : { value: de(n, 0), unit: t["unit.W"] };
}
function de(n, t) {
  return Number.isFinite(n) ? n.toFixed(t) : "—";
}
function Je(n) {
  const { pv: t, load: e, battery: o, grid: r, hints: s, direct: i, overrides: a } = n, l = typeof a?.battery_power == "string" && a.battery_power.trim() !== "", c = (V) => Object.values(V).every((J) => J !== null);
  if (!l) {
    const V = c(i) ? i : null;
    return {
      flows: V ?? Qe(t, e, o, r, s),
      hasDirectFlows: V !== null,
      externalBattery: l
    };
  }
  const d = (V, J) => typeof a[V] == "string" && a[V].trim() ? Math.max(0, J ?? 0) : null, h = d("pv_to_grid_power", i.pvToGrid) ?? Math.max(0, r === null ? i.pvToGrid ?? 0 : -r), y = Math.max(0, (t ?? (i.pvToHome ?? 0) + (i.pvToBattery ?? 0) + (i.pvToGrid ?? 0)) - h), u = Math.max(0, r ?? (i.gridToHome ?? 0) + (i.gridToBattery ?? 0)), g = Math.max(0, e ?? (i.pvToHome ?? 0) + (i.gridToHome ?? 0) + (i.batteryToHome ?? 0)), f = d("battery_to_home_power", i.batteryToHome) ?? Math.min(g, Math.max(0, -(o ?? 0))), b = Math.max(0, g - f), E = d("pv_to_home_power", i.pvToHome), x = d("grid_to_home_power", i.gridToHome), k = d("pv_to_battery_power", i.pvToBattery), M = d("grid_to_battery_power", i.gridToBattery), N = Math.max(0, y - (k ?? 0)), B = Math.max(0, u - (M ?? 0)), K = Math.max(0, b - B), L = Math.min(N, b), W = x !== null ? b - x : Math.max(K, i.pvToHome ?? L), R = E ?? Math.min(L, Math.max(0, W)), G = x ?? Math.min(B, Math.max(0, b - R)), Z = Math.max(0, y - R), _ = Math.max(0, u - G), A = Math.max(0, o ?? 0), H = Math.max(0, i.pvToBattery ?? s.pvChargingPower ?? 0), j = Math.max(0, i.gridToBattery ?? s.inverterChargingPower ?? 0), et = j > 0 ? H / (H + j) : 1, X = M === null ? Math.max(A * et, A - _) : Math.max(0, A - M), P = k ?? Math.min(Z, X), U = M ?? Math.min(_, Math.max(0, A - P));
  return {
    flows: { pvToHome: R, gridToHome: G, batteryToHome: f, pvToBattery: P, gridToBattery: U, pvToGrid: h },
    hasDirectFlows: c(i),
    externalBattery: l
  };
}
function Qe(n, t, e, o, r = {}) {
  const s = Math.max(0, n ?? 0), i = Math.max(0, t ?? 0), a = Math.max(0, e ?? 0), l = Math.max(0, -(e ?? 0)), c = Math.max(0, o ?? 0), d = Math.max(0, -(o ?? 0)), h = to(r.powerFlowSummary), y = eo(r.powerFlowSummary), u = h !== null ? ro(i, h, {
    pv: s,
    battery: l,
    grid: c
  }) : Lt(i, s, l, c), g = io(
    a,
    y,
    r.pvChargingPower ?? null,
    r.inverterChargingPower ?? null,
    s,
    c,
    u.pv,
    u.grid
  ), f = Math.min(
    d,
    Math.max(0, s - u.pv - g.pv)
  ), b = Math.max(
    0,
    c - u.grid - g.grid
  );
  return {
    pvToHome: u.pv,
    pvToBattery: g.pv,
    pvToGrid: f,
    batteryToHome: u.battery,
    gridToHome: u.grid + b,
    gridToBattery: g.grid
  };
}
function to(n) {
  if (!n) return null;
  const t = n.match(/(?:^|\|)\s*Load:\s*([^|]+)/);
  return t ? oo(t[1]) : null;
}
function eo(n) {
  if (!n) return null;
  const t = n.match(/(?:^|\|)\s*Battery:\s*([^|]+)/);
  if (!t) return null;
  const e = t[1];
  return e.includes("Charging from PV + Utility") ? "mixed" : e.includes("Charging from PV") ? "pv" : e.includes("Charging from Utility") ? "grid" : null;
}
function oo(n) {
  const t = /* @__PURE__ */ new Set();
  return n.includes("PV") && t.add("pv"), n.includes("Battery") && t.add("battery"), n.includes("Utility") && t.add("grid"), t.size ? t : null;
}
function ro(n, t, e) {
  const o = Object.keys(e).filter((i) => t.has(i) && e[i] > 0).map((i) => ({ source: i, power: e[i] }));
  if (!o.length)
    return Lt(n, e.pv, e.battery, e.grid);
  const r = o.reduce((i, a) => i + a.power, 0);
  if (r <= 0)
    return Lt(n, e.pv, e.battery, e.grid);
  const s = { pv: 0, battery: 0, grid: 0 };
  for (const i of o)
    s[i.source] = i.power / r * n;
  return s;
}
function Lt(n, t, e, o) {
  const r = Math.min(t, n), s = Math.max(0, n - r), i = Math.min(e, s), a = Math.max(0, s - i), l = Math.min(o, a);
  return {
    pv: r,
    battery: i,
    grid: l
  };
}
function io(n, t, e, o, r, s, i, a) {
  if (n <= 0)
    return { pv: 0, grid: 0 };
  const l = Math.max(0, r - i), c = Math.max(0, s - a), d = Math.max(0, e ?? 0), h = Math.max(0, o ?? 0), y = d > 0 ? Math.min(l, d) : l, u = h > 0 ? Math.min(c, h) : c;
  if (t === "pv")
    return { pv: Math.min(n, y), grid: 0 };
  if (t === "grid")
    return { pv: 0, grid: Math.min(n, u) };
  if (t === "mixed" || d > 0 || h > 0) {
    const b = Math.min(n, y), E = Math.min(
      Math.max(0, n - b),
      u
    );
    return {
      pv: b,
      grid: E
    };
  }
  const g = Math.min(l, n), f = Math.min(c, Math.max(0, n - g));
  return {
    pv: g,
    grid: f
  };
}
function so(n, t, e) {
  const o = Math.max(0, n ?? 0), r = Math.max(0, t ?? 0), s = Math.max(0, e ?? 0), i = o + r + s;
  return i <= 0 ? {
    pv: 0,
    battery: 0,
    grid: 0,
    unused: 0,
    totals: { pv: 0, battery: 0, grid: 0 }
  } : {
    pv: o / i,
    battery: r / i,
    grid: s / i,
    unused: 0,
    totals: { pv: o, battery: r, grid: s }
  };
}
function no(n, t, e, o) {
  const r = Math.max(0, t ?? 0), s = Math.max(0, -(e ?? 0)), i = Math.max(0, o ?? 0), a = r + s + i, l = n.pvToHome + n.batteryToHome + n.gridToHome, c = Math.max(l, a);
  return c <= 0 ? { pv: 0, battery: 0, grid: 0, unused: 0 } : {
    pv: n.pvToHome / c,
    battery: n.batteryToHome / c,
    grid: n.gridToHome / c,
    unused: Math.max(0, (c - l) / c)
  };
}
function ao(n) {
  return n === null || !Number.isFinite(n) ? "#7cff8f" : `hsl(${Math.max(0, Math.min(100, n)) / 100 * 130}, 85%, 55%)`;
}
const wt = {
  pv: "#00f6ff",
  pv_secondary: "#2a56d4",
  home: "#b975ff",
  home_secondary: "#d95ac6",
  battery: "#7cff8f",
  battery_secondary: "#13b6a8",
  grid: "#ffb454",
  grid_secondary: "#e26257"
}, lo = Object.keys(
  wt
), co = /^#(?:[0-9a-fA-F]{3}|[0-9a-fA-F]{4}|[0-9a-fA-F]{6}|[0-9a-fA-F]{8})$/, ho = /^(?:rgb|rgba|hsl|hsla)\([^\n\r]+\)$/i, yo = /^var\(\s*--[A-Za-z0-9_-]+\s*\)$/, po = /^[A-Za-z][A-Za-z0-9-]*$/;
function _o(n, t) {
  const e = n?.trim();
  return e && (co.test(e) || ho.test(e) || yo.test(e) || po.test(e)) ? e : t;
}
function uo(n) {
  const t = { ...wt };
  for (const e of lo)
    t[e] = _o(n?.[e], wt[e]);
  return t;
}
function fo(n) {
  return [
    `--eybond-color-pv: ${n.pv}`,
    `--eybond-color-pv-secondary: ${n.pv_secondary}`,
    `--eybond-color-home: ${n.home}`,
    `--eybond-color-home-secondary: ${n.home_secondary}`,
    `--eybond-color-battery: ${n.battery}`,
    `--eybond-color-battery-secondary: ${n.battery_secondary}`,
    `--eybond-color-grid: ${n.grid}`,
    `--eybond-color-grid-secondary: ${n.grid_secondary}`
  ].join("; ");
}
const ve = {
  "node.pv": "PV",
  "node.home": "Home",
  "node.battery": "Battery",
  "node.grid": "Grid",
  "suffix.today": "today",
  "unit.W": "W",
  "unit.kW": "kW",
  "unit.V": "V",
  "unit.Hz": "Hz",
  "unit.kWh": "kWh",
  "unit.Wh": "Wh",
  "err.no_sensors": "No EyeBond Local sensors found for device {device}. Check that the integration is loaded and the device id is correct.",
  "err.need_device": "You need to specify a device",
  "err.invalid_config": "Invalid configuration",
  loading: "Loading…",
  "editor.device": "Device",
  "editor.name": "Card title (optional)",
  "editor.show_power_flow": "Show power flow diagram",
  "editor.show_charts": "Show history charts",
  "editor.show_pv": "Show PV (solar) node",
  "editor.show_grid": "Show Grid node",
  "editor.show_battery": "Show Battery node",
  "editor.auto_hide_nodes": "Auto-hide nodes without data",
  "editor.icon_scale": "Icon scale",
  "editor.text_scale": "Text scale",
  "editor.weather_entity": "Weather entity (optional)",
  "editor.color_pv": "PV current power color (optional)",
  "editor.color_pv_secondary": "PV daily generation color (optional)",
  "editor.color_home": "Home current power color (optional)",
  "editor.color_home_secondary": "Home daily energy color (optional)",
  "editor.color_battery": "Battery primary color (optional)",
  "editor.color_battery_secondary": "Battery secondary chart color (optional)",
  "editor.color_grid": "Grid live power color (optional)",
  "editor.color_grid_secondary": "Grid daily import color (optional)",
  "editor.override_pv_power": "PV power entity (optional)",
  "editor.override_output_power": "Load power entity (optional)",
  "editor.override_battery_percent": "Battery SoC entity (optional)",
  "editor.override_battery_voltage": "Battery voltage entity (optional)",
  "editor.override_battery_power": "Battery power entity (optional)",
  "editor.override_grid_power": "Grid power entity (optional)",
  "editor.override_grid_voltage": "Grid voltage entity (optional)",
  "editor.override_grid_frequency": "Grid frequency entity (optional)",
  "editor.override_pv_energy_today": "PV daily energy entity (optional)",
  "editor.override_load_energy_today": "Home daily energy entity (optional)",
  "editor.override_battery_charge_energy_today": "Battery charge today entity (optional)",
  "editor.override_battery_discharge_energy_today": "Battery discharge today entity (optional)",
  "editor.override_grid_import_energy_today": "Grid import today entity (optional)",
  "editor.override_grid_export_energy_today": "Grid export today entity (optional)",
  "editor.override_pv_to_home_power": "PV to Home flow entity (optional)",
  "editor.override_pv_to_battery_power": "PV to Battery flow entity (optional)",
  "editor.override_pv_to_grid_power": "PV to Grid flow entity (optional)",
  "editor.override_battery_to_home_power": "Battery to Home flow entity (optional)",
  "editor.override_grid_to_home_power": "Grid to Home flow entity (optional)",
  "editor.override_grid_to_battery_power": "Grid to Battery flow entity (optional)",
  "editor.override_pv_to_home_today": "PV to Home daily energy entity (optional)",
  "editor.override_battery_to_home_today": "Battery to Home daily energy entity (optional)",
  "editor.override_grid_to_home_today": "Grid to Home daily energy entity (optional)",
  "weather.cloud_cover": "Cloud cover"
}, go = {
  "node.pv": "Сонячні панелі",
  "node.home": "Дім",
  "node.battery": "Батарея",
  "node.grid": "Мережа",
  "suffix.today": "сьогодні",
  "unit.W": "Вт",
  "unit.kW": "кВт",
  "unit.V": "В",
  "unit.Hz": "Гц",
  "unit.kWh": "кВт·г",
  "unit.Wh": "Вт·г",
  "err.no_sensors": "Не знайдено сенсорів EyeBond Local для пристрою {device}. Переконайтеся, що інтеграція завантажена і ідентифікатор пристрою вказаний правильно.",
  "err.need_device": "Потрібно вказати пристрій",
  "err.invalid_config": "Некоректна конфігурація",
  loading: "Завантаження…",
  "editor.device": "Пристрій",
  "editor.name": "Заголовок картки (необов'язково)",
  "editor.show_power_flow": "Показувати схему потоків",
  "editor.show_charts": "Показувати графіки історії",
  "editor.show_pv": "Показувати вузол PV (сонце)",
  "editor.show_grid": "Показувати вузол мережі",
  "editor.show_battery": "Показувати вузол батареї",
  "editor.auto_hide_nodes": "Автоматично ховати вузли без даних",
  "editor.icon_scale": "Масштаб іконок",
  "editor.text_scale": "Масштаб тексту",
  "editor.weather_entity": "Сутність погоди (необов'язково)",
  "editor.color_pv": "Колір поточної потужності PV (необов'язково)",
  "editor.color_pv_secondary": "Колір денної генерації PV (необов'язково)",
  "editor.color_home": "Колір поточної потужності Дому (необов'язково)",
  "editor.color_home_secondary": "Колір денної енергії Дому (необов'язково)",
  "editor.color_battery": "Основний колір Батареї (необов'язково)",
  "editor.color_battery_secondary": "Вторинний колір графіка Батареї (необов'язково)",
  "editor.color_grid": "Колір живої потужності Мережі (необов'язково)",
  "editor.color_grid_secondary": "Колір денного імпорту Мережі (необов'язково)",
  "editor.override_pv_power": "Сутність потужності PV (необов'язково)",
  "editor.override_output_power": "Сутність потужності навантаження (необов'язково)",
  "editor.override_battery_percent": "Сутність заряду батареї (необов'язково)",
  "editor.override_battery_voltage": "Сутність напруги батареї (необов'язково)",
  "editor.override_battery_power": "Сутність потужності батареї (необов'язково)",
  "editor.override_grid_power": "Сутність потужності мережі (необов'язково)",
  "editor.override_grid_voltage": "Сутність напруги мережі (необов'язково)",
  "editor.override_grid_frequency": "Сутність частоти мережі (необов'язково)",
  "editor.override_pv_energy_today": "Сутність денної енергії PV (необов'язково)",
  "editor.override_load_energy_today": "Сутність денної енергії дому (необов'язково)",
  "editor.override_battery_charge_energy_today": "Сутність денного заряду батареї (необов'язково)",
  "editor.override_battery_discharge_energy_today": "Сутність денного розряду батареї (необов'язково)",
  "editor.override_grid_import_energy_today": "Сутність денного імпорту з мережі (необов'язково)",
  "editor.override_grid_export_energy_today": "Сутність денного експорту в мережу (необов'язково)",
  "editor.override_pv_to_home_power": "Сутність потоку PV → Дім (необов'язково)",
  "editor.override_pv_to_battery_power": "Сутність потоку PV → Батарея (необов'язково)",
  "editor.override_pv_to_grid_power": "Сутність потоку PV → Мережа (необов'язково)",
  "editor.override_battery_to_home_power": "Сутність потоку Батарея → Дім (необов'язково)",
  "editor.override_grid_to_home_power": "Сутність потоку Мережа → Дім (необов'язково)",
  "editor.override_grid_to_battery_power": "Сутність потоку Мережа → Батарея (необов'язково)",
  "editor.override_pv_to_home_today": "Сутність денної енергії PV → Дім (необов'язково)",
  "editor.override_battery_to_home_today": "Сутність денної енергії Батарея → Дім (необов'язково)",
  "editor.override_grid_to_home_today": "Сутність денної енергії Мережа → Дім (необов'язково)",
  "weather.cloud_cover": "Хмарність"
}, mo = {
  "node.pv": "Солнечные панели",
  "node.home": "Дом",
  "node.battery": "Батарея",
  "node.grid": "Сеть",
  "suffix.today": "сегодня",
  "unit.W": "Вт",
  "unit.kW": "кВт",
  "unit.V": "В",
  "unit.Hz": "Гц",
  "unit.kWh": "кВт·ч",
  "unit.Wh": "Вт·ч",
  "err.no_sensors": "Не найдено сенсоров EyeBond Local для устройства {device}. Убедитесь, что интеграция загружена и идентификатор устройства указан правильно.",
  "err.need_device": "Необходимо указать устройство",
  "err.invalid_config": "Некорректная конфигурация",
  loading: "Загрузка…",
  "editor.device": "Устройство",
  "editor.name": "Заголовок карточки (необязательно)",
  "editor.show_power_flow": "Показывать схему потоков",
  "editor.show_charts": "Показывать графики истории",
  "editor.show_pv": "Показывать узел PV (солнце)",
  "editor.show_grid": "Показывать узел сети",
  "editor.show_battery": "Показывать узел батареи",
  "editor.auto_hide_nodes": "Автоматически скрывать узлы без данных",
  "editor.icon_scale": "Масштаб иконок",
  "editor.text_scale": "Масштаб текста",
  "editor.weather_entity": "Сущность погоды (необязательно)",
  "editor.color_pv": "Цвет текущей мощности PV (необязательно)",
  "editor.color_pv_secondary": "Цвет дневной генерации PV (необязательно)",
  "editor.color_home": "Цвет текущей мощности дома (необязательно)",
  "editor.color_home_secondary": "Цвет дневной энергии дома (необязательно)",
  "editor.color_battery": "Основной цвет батареи (необязательно)",
  "editor.color_battery_secondary": "Вторичный цвет графика батареи (необязательно)",
  "editor.color_grid": "Цвет живой мощности сети (необязательно)",
  "editor.color_grid_secondary": "Цвет дневного импорта сети (необязательно)",
  "editor.override_pv_power": "Сущность мощности PV (необязательно)",
  "editor.override_output_power": "Сущность мощности нагрузки (необязательно)",
  "editor.override_battery_percent": "Сущность заряда батареи (необязательно)",
  "editor.override_battery_voltage": "Сущность напряжения батареи (необязательно)",
  "editor.override_battery_power": "Сущность мощности батареи (необязательно)",
  "editor.override_grid_power": "Сущность мощности сети (необязательно)",
  "editor.override_grid_voltage": "Сущность напряжения сети (необязательно)",
  "editor.override_grid_frequency": "Сущность частоты сети (необязательно)",
  "editor.override_pv_energy_today": "Сущность дневной энергии PV (необязательно)",
  "editor.override_load_energy_today": "Сущность дневной энергии дома (необязательно)",
  "editor.override_battery_charge_energy_today": "Сущность дневного заряда батареи (необязательно)",
  "editor.override_battery_discharge_energy_today": "Сущность дневного разряда батареи (необязательно)",
  "editor.override_grid_import_energy_today": "Сущность дневного импорта из сети (необязательно)",
  "editor.override_grid_export_energy_today": "Сущность дневного экспорта в сеть (необязательно)",
  "editor.override_pv_to_home_power": "Сущность потока PV → Дом (необязательно)",
  "editor.override_pv_to_battery_power": "Сущность потока PV → Батарея (необязательно)",
  "editor.override_pv_to_grid_power": "Сущность потока PV → Сеть (необязательно)",
  "editor.override_battery_to_home_power": "Сущность потока Батарея → Дом (необязательно)",
  "editor.override_grid_to_home_power": "Сущность потока Сеть → Дом (необязательно)",
  "editor.override_grid_to_battery_power": "Сущность потока Сеть → Батарея (необязательно)",
  "editor.override_pv_to_home_today": "Сущность дневной энергии PV → Дом (необязательно)",
  "editor.override_battery_to_home_today": "Сущность дневной энергии Батарея → Дом (необязательно)",
  "editor.override_grid_to_home_today": "Сущность дневной энергии Сеть → Дом (необязательно)",
  "weather.cloud_cover": "Облачность"
}, vo = {
  en: ve,
  uk: go,
  ru: mo
};
function Pt(n) {
  const t = (n || "en").split("-")[0].toLowerCase(), e = vo[t] || {}, o = { ...ve };
  for (const r of Object.keys(e)) {
    const s = e[r];
    s !== void 0 && (o[r] = s);
  }
  return o;
}
function Bt(n, t) {
  const e = customElements.get(n);
  if (!e) {
    customElements.define(n, t);
    return;
  }
  e !== t && console.warn(
    `[eybond-local-card] custom element already defined: ${n}`
  );
}
function bo(n) {
  window.customCards = window.customCards || [], !window.customCards.some((t) => t.type === n.type) && window.customCards.push(n);
}
var wo = Object.defineProperty, T = (n, t, e, o) => {
  for (var r = void 0, s = n.length - 1, i; s >= 0; s--)
    (i = n[s]) && (r = i(t, e, r) || r);
  return r && wo(t, e, r), r;
};
const $o = 1, xo = 34;
function he(n) {
  return !Number.isFinite(n) || n <= 0 ? 1 : Math.min(1.6, Math.max(0.8, n));
}
const m = {
  pv: { x: 180, y: 55 },
  grid: { x: 50, y: 160 },
  battery: { x: 310, y: 160 },
  home: { x: 180, y: 265 }
}, To = {
  pv: 30,
  grid: 32,
  battery: 36,
  home: 42
};
class $ extends tt {
  constructor() {
    super(...arguments), this.i18n = Pt("en"), this.colors = wt, this.pvPower = null, this.loadPower = null, this.batteryPower = null, this.showBatteryPower = !1, this.gridPower = null, this.batterySoc = null, this.flows = {
      pvToHome: 0,
      pvToBattery: 0,
      pvToGrid: 0,
      batteryToHome: 0,
      gridToHome: 0,
      gridToBattery: 0
    }, this.homeShares = {
      pv: 0,
      battery: 0,
      grid: 0,
      unused: 0
    }, this.pvTodayKwh = null, this.homeTodayKwh = null, this.homeSplitTotals = null, this.batteryChargeToday = null, this.batteryDischargeToday = null, this.gridVoltage = null, this.gridFrequency = null, this.gridImportToday = null, this.gridExportToday = null, this.gridExportEnabled = !1, this.weatherCondition = null, this.cloudCoverage = null, this.isNight = !1, this.showPv = !0, this.showGrid = !0, this.showBattery = !0, this.iconScale = 1, this.textScale = 1, this._uid = Math.random().toString(36).slice(2, 8);
  }
  _iconScale() {
    return he(this.iconScale);
  }
  _textScale() {
    return he(this.textScale);
  }
  /**
   * Text inside a node group is already visually multiplied by the group's
   * icon transform, so it gets textScale ÷ iconScale — text size then tracks
   * `text_scale` alone instead of compounding with `icon_scale`.
   */
  _groupTextScale() {
    return this._textScale() / this._iconScale();
  }
  /**
   * Vertical gap between stacked label lines inside a node group. Grows with
   * the *visual* text size so enlarged text never overlaps the line above it
   * (visual gap = base × max(iconScale, textScale)).
   */
  _stackGap(t) {
    return t * Math.max(1, this._groupTextScale());
  }
  _nodeRadius(t) {
    return To[t] * this._iconScale();
  }
  _nodeTransform(t) {
    const e = this._iconScale();
    if (e === 1) return "";
    const { x: o, y: r } = m[t];
    return `translate(${o} ${r}) scale(${e}) translate(${-o} ${-r})`;
  }
  _nodeGroupStyle() {
    return `--elc-text-scale: ${this._groupTextScale().toFixed(3)}`;
  }
  /** Which of the six physical flows are visible given the hidden nodes. */
  _flowVisibility() {
    return {
      pvToHome: this.showPv,
      pvToBattery: this.showPv && this.showBattery,
      pvToGrid: this.showPv && this.showGrid,
      batteryToHome: this.showBattery,
      gridToHome: this.showGrid,
      gridToBattery: this.showGrid && this.showBattery
    };
  }
  /**
   * ViewBox tightens around the visible nodes (hidden PV crops the top,
   * hidden grid/battery crop the sides) and grows when enlarged icons or
   * text stacks would otherwise spill past the default 360×385 bounds.
   */
  _viewBox() {
    const t = this._iconScale(), e = Math.max(1, this._groupTextScale()), o = Math.max(92 * t, 92 * this._textScale()), r = this.showPv ? Math.min(0, m.pv.y - (24 + 28 * e + 12) * t + 9) : Math.min(108, m.grid.y - 38 * t - 6), s = Math.max(
      385,
      m.home.y + (62 + 36 * e) * t + 12
    ), i = this.showGrid ? 0 : Math.max(0, m.home.x - o), a = this.showBattery ? 360 : Math.min(
      360,
      m.home.x + Math.max(
        o,
        this.showPv && this.weatherCondition ? 138 : 0
      )
    );
    return `${i.toFixed(0)} ${r.toFixed(0)} ${(a - i).toFixed(0)} ${(s - r).toFixed(0)}`;
  }
  static {
    this.styles = At`
    :host {
      display: block;
      width: 100%;
      --eybond-color-pv: #00f6ff;
      --eybond-color-home: #b975ff;
      --eybond-color-battery: #7cff8f;
      --eybond-color-grid: #ffb454;
    }

    svg {
      width: 100%;
      height: auto;
      max-width: 460px;
      margin: 0 auto;
      display: block;
      overflow: visible;
    }

    /* ---- flow lines ---- */

    .line {
      fill: none;
      stroke: rgba(255, 255, 255, 0.07);
      stroke-width: 2;
      stroke-linecap: round;
      transition: stroke 0.4s ease;
    }

    .line.active {
      stroke: var(--flow-color, #fff);
      stroke-width: 2.8;
      stroke-dasharray: 7 9;
      filter: drop-shadow(0 0 5px var(--flow-color, #fff));
      animation: flow 1.4s linear infinite;
    }

    @keyframes flow {
      from {
        stroke-dashoffset: 16;
      }
      to {
        stroke-dashoffset: 0;
      }
    }

    /* ---- node styling ---- */

    .node {
      transition: filter 0.3s ease, opacity 0.3s ease;
      cursor: pointer;
    }

    .node.idle {
      opacity: 0.55;
    }

    .node .node-value {
      font-size: calc(15px * var(--elc-text-scale, 1));
      font-weight: 700;
      fill: #fff;
      text-anchor: middle;
      font-variant-numeric: tabular-nums;
      font-family: -apple-system, system-ui, "Segoe UI", sans-serif;
    }

    .node .node-unit {
      font-size: calc(10px * var(--elc-text-scale, 1));
      fill: rgba(255, 255, 255, 0.55);
      text-anchor: middle;
      font-family: -apple-system, system-ui, sans-serif;
      letter-spacing: 0.05em;
    }

    .node .node-sub {
      font-size: calc(9px * var(--elc-text-scale, 1));
      fill: rgba(255, 255, 255, 0.45);
      text-anchor: middle;
      font-family: -apple-system, system-ui, sans-serif;
      letter-spacing: 0.04em;
      text-transform: uppercase;
    }

    /* ---- solar panel ---- */

    .panel-body {
      fill: rgba(10, 18, 32, 0.92);
      stroke: var(--node-accent, #00f6ff);
      stroke-width: 1.5;
      transition: filter 0.3s ease;
    }

    .node.active .panel-body {
      filter: drop-shadow(0 0 8px var(--node-accent, #00f6ff));
    }

    .panel-cells line {
      stroke: var(--node-accent, #00f6ff);
      stroke-width: 0.8;
      opacity: 0.25;
      transition: opacity 0.3s ease;
    }

    .node.active .panel-cells line {
      opacity: 0.5;
      animation: cellPulse 2.4s ease-in-out infinite;
    }

    @keyframes cellPulse {
      0%, 100% { opacity: 0.35; }
      50% { opacity: 0.75; }
    }

    .panel-pole {
      stroke: var(--node-accent, #00f6ff);
      opacity: 0.5;
      stroke-linecap: round;
    }

    .node.idle .panel-body {
      stroke: var(--node-accent, #00f6ff);
      stroke-opacity: 0.3;
    }

    .node.idle .panel-cells line {
      stroke: var(--node-accent, #00f6ff);
      opacity: 0.15;
    }

    /* energy sparks — small dots rising from the panel when generating */
    .spark {
      display: none;
    }
    .node.active .spark {
      display: block;
    }

    /* ---- weather icon ---- */

    .weather-icon {
      opacity: 0.9;
    }

    /* ---- battery ---- */

    .battery-body {
      fill: rgba(12, 16, 24, 0.85);
      stroke: rgba(255, 255, 255, 0.35);
      stroke-width: 2;
      transition: stroke 0.3s ease, filter 0.3s ease;
    }

    .node.active .battery-body {
      stroke: var(--eybond-color-battery, #7cff8f);
      filter: drop-shadow(0 0 10px var(--eybond-color-battery, #7cff8f));
    }

    .battery-terminal {
      fill: rgba(255, 255, 255, 0.55);
      transition: fill 0.3s ease;
    }

    .node.active .battery-terminal {
      fill: var(--eybond-color-battery, #7cff8f);
    }

    /* ---- power tower ---- */

    .tower line,
    .tower path {
      stroke: var(--grid-color, #ffb454);
      stroke-width: 2;
      stroke-linecap: round;
      stroke-linejoin: round;
      fill: none;
      filter: drop-shadow(0 0 4px var(--grid-color, #ffb454));
    }

    .node.idle .tower line,
    .node.idle .tower path {
      filter: none;
      stroke: var(--grid-color, #ffb454);
      stroke-opacity: 0.5;
    }

    /* Power line wires at the top — animate dashes when active to show
       electricity running through them. */
    .tower-wires line {
      stroke-width: 2.2;
    }
    .node.active .tower-wires line {
      stroke-dasharray: 4 3;
      animation: wireFlow 0.7s linear infinite;
    }
    @keyframes wireFlow {
      from { stroke-dashoffset: 7; }
      to { stroke-dashoffset: 0; }
    }

    /* ---- house ---- */

    .house {
      fill: var(--home-color, #b975ff);
      stroke: var(--home-color, #b975ff);
      stroke-width: 1.2;
      stroke-linejoin: round;
      filter: drop-shadow(0 0 5px var(--home-color, #b975ff));
    }

    .node.idle .house {
      filter: none;
      fill: var(--home-color, #b975ff);
      stroke: var(--home-color, #b975ff);
      fill-opacity: 0.5;
      stroke-opacity: 0.5;
    }

    .home-ring-bg {
      fill: none;
      stroke: rgba(255, 255, 255, 0.09);
      stroke-width: 4;
    }

    .home-ring-seg {
      fill: none;
      stroke-width: 4;
      stroke-linecap: butt;
      transition: stroke-dasharray 0.4s ease;
    }

    .home-ring-seg.pv {
      stroke: var(--eybond-color-pv, #00f6ff);
      filter: drop-shadow(0 0 3px var(--eybond-color-pv, #00f6ff));
    }
    .home-ring-seg.battery {
      stroke: var(--eybond-color-battery, #7cff8f);
      filter: drop-shadow(0 0 3px var(--eybond-color-battery, #7cff8f));
    }
    .home-ring-seg.grid {
      stroke: var(--eybond-color-grid, #ffb454);
      filter: drop-shadow(0 0 3px var(--eybond-color-grid, #ffb454));
    }

    /* flow-power labels placed on active flow lines */
    .flow-label {
      font-size: calc(11px * var(--elc-text-scale, 1));
      font-weight: 700;
      fill: var(--flow-color, #fff);
      text-anchor: middle;
      font-variant-numeric: tabular-nums;
      font-family: -apple-system, system-ui, sans-serif;
      paint-order: stroke;
      stroke: #0b1220;
      stroke-width: 3;
      stroke-linejoin: round;
    }

    /* segment labels on the home ring */
    .ring-label {
      font-size: calc(9.5px * var(--elc-text-scale, 1));
      font-weight: 700;
      text-anchor: middle;
      dominant-baseline: central;
      font-variant-numeric: tabular-nums;
      font-family: -apple-system, system-ui, sans-serif;
      paint-order: stroke;
      stroke: #0b1220;
      stroke-width: 2.5;
      stroke-linejoin: round;
    }
    .ring-label.pv {
      fill: var(--eybond-color-pv, #00f6ff);
    }
    .ring-label.battery {
      fill: var(--eybond-color-battery, #7cff8f);
    }
    .ring-label.grid {
      fill: var(--eybond-color-grid, #ffb454);
    }

    /* battery liquid waves */
    .liquid-fill {
      transition: fill 0.4s ease;
    }

    /* per-node sub-info (today kWh / V / Hz) */
    .node-info {
      font-size: calc(9.5px * var(--elc-text-scale, 1));
      fill: rgba(255, 255, 255, 0.55);
      text-anchor: middle;
      font-family: -apple-system, system-ui, sans-serif;
      letter-spacing: 0.03em;
    }
    .node-info em {
      font-style: normal;
      fill: rgba(255, 255, 255, 0.85);
      font-weight: 600;
    }

    /* Node name caption (PV / Home / Battery / Grid). Matches .node-info in
       size and letter-spacing but gets highlighted in the node accent color
       when the node is active (participating in a flow). */
    .node-label {
      font-size: calc(9.5px * var(--elc-text-scale, 1));
      text-anchor: middle;
      font-family: -apple-system, system-ui, sans-serif;
      letter-spacing: 0.04em;
      fill: rgba(255, 255, 255, 0.55);
      font-weight: 500;
      transition: fill 0.3s ease, font-weight 0.3s ease;
    }
    .node.active .node-label {
      fill: var(--node-accent, #ffffff);
      font-weight: 700;
    }

     /* prominent daily-total line, colored per-node via inline style. PV/Home
       accumulated values intentionally use the secondary palette so they match
       the paired secondary series in the history charts. */
    .node-total {
      font-size: calc(12.5px * var(--elc-text-scale, 1));
      font-weight: 700;
      text-anchor: middle;
      font-variant-numeric: tabular-nums;
      font-family: -apple-system, system-ui, sans-serif;
      letter-spacing: 0.01em;
    }

    /* larger current-power line (used by Home). Same coloring convention. */
    .node-value-lg {
      font-size: calc(15px * var(--elc-text-scale, 1));
      font-weight: 700;
      text-anchor: middle;
      font-variant-numeric: tabular-nums;
      font-family: -apple-system, system-ui, sans-serif;
      letter-spacing: -0.01em;
    }
  `;
  }
  render() {
    const t = this._activations(), e = this.batterySoc, o = ao(e), r = e !== null ? Math.max(0, Math.min(100, e)) : 0;
    return z`
      <svg
        viewBox="${this._viewBox()}"
        role="img"
        aria-label="Power flow"
        style="${fo(this.colors)}; --elc-text-scale: ${this._textScale()}"
      >
        <defs>
          <clipPath id="battery-clip-${this._uid}">
            <rect x="-18" y="-30" width="36" height="60" rx="5" ry="5" />
          </clipPath>
          <linearGradient
            id="soc-grad-${this._uid}"
            x1="0"
            y1="1"
            x2="0"
            y2="0"
          >
            <stop offset="0" stop-color=${o} stop-opacity="0.95" />
            <stop offset="1" stop-color=${o} stop-opacity="0.55" />
          </linearGradient>
        </defs>

        ${this._renderLines(t)}
        ${this._renderFlowLabels(t)}
        ${this.showPv ? p`<g transform="${this._nodeTransform("pv")}" style="${this._nodeGroupStyle()}" @click=${() => this._emitNodeClick("pv")}>
              ${this._renderSolarPanel(
      t.pvToHome || t.pvToBattery || t.pvToGrid
    )}
            </g>
            ${this._renderWeather()}` : v}
        ${this.showGrid ? p`<g transform="${this._nodeTransform("grid")}" style="${this._nodeGroupStyle()}" @click=${() => this._emitNodeClick("grid")}>
              ${this._renderGridTower(
      t.gridToHome || t.gridToBattery || t.pvToGrid
    )}
            </g>` : v}
        ${this.showBattery ? p`<g transform="${this._nodeTransform("battery")}" style="${this._nodeGroupStyle()}" @click=${() => this._emitNodeClick("battery")}>
              ${this._renderBattery(
      t.pvToBattery || t.gridToBattery || t.batteryToHome,
      r,
      e
    )}
            </g>` : v}
        <g transform="${this._nodeTransform("home")}" style="${this._nodeGroupStyle()}" @click=${() => this._emitNodeClick("home")}>
          ${this._renderHouse(
      t.pvToHome || t.batteryToHome || t.gridToHome
    )}
        </g>
      </svg>
    `;
  }
  // ---------- Flow power labels ----------
  _renderFlowLabels(t) {
    const e = {
      pvToHome: { dx: 28, dy: -8 },
      // right of vertical (unchanged)
      pvToGrid: { dx: 25, dy: 11 },
      // inside diamond, top-left quad
      pvToBattery: { dx: -25, dy: 11 },
      // inside diamond, top-right quad
      gridToHome: { dx: 25, dy: -11 },
      // inside diamond, bottom-left quad
      batteryToHome: { dx: -25, dy: -11 },
      // inside diamond, bottom-right quad
      gridToBattery: { dx: 0, dy: -20 }
      // above horizontal, left third
    }, o = (a, l, c = 0.5) => ({
      x: a.x + (l.x - a.x) * c,
      y: a.y + (l.y - a.y) * c
    }), r = this._flowVisibility(), s = [
      { key: "pvToHome", from: m.pv, to: m.home },
      { key: "pvToBattery", from: m.pv, to: m.battery },
      { key: "pvToGrid", from: m.pv, to: m.grid },
      { key: "batteryToHome", from: m.battery, to: m.home },
      { key: "gridToHome", from: m.grid, to: m.home },
      { key: "gridToBattery", from: m.grid, to: m.battery, t: 0.3 }
    ].filter((a) => r[a.key]), i = Math.max(1, this._textScale());
    return p`
      ${s.map((a) => {
      if (!t[a.key]) return v;
      const l = Tt(this.flows[a.key], this.i18n), c = o(a.from, a.to, a.t), d = e[a.key];
      return p`
          <text
            class="flow-label"
            x=${c.x + d.dx * i}
            y=${c.y + d.dy * i}
            style=${`--flow-color: ${this._flowColor(a.key)}`}
          >${l.value} ${l.unit}</text>
        `;
    })}
    `;
  }
  _flowColor(t) {
    switch (t) {
      case "pvToHome":
      case "pvToBattery":
      case "pvToGrid":
        return this.colors.pv;
      case "batteryToHome":
        return this.colors.battery;
      case "gridToHome":
      case "gridToBattery":
        return this.colors.grid;
    }
  }
  _emitNodeClick(t) {
    this.dispatchEvent(
      new CustomEvent("node-click", {
        detail: { node: t },
        bubbles: !0,
        composed: !0
      })
    );
  }
  _activations() {
    const t = {};
    for (const e of Object.keys(this.flows))
      t[e] = (this.flows[e] ?? 0) > $o;
    return t;
  }
  // ---------- Lines ----------
  _renderLines(t) {
    const e = (d, h, y, u) => {
      const g = h.x - d.x, f = h.y - d.y, b = Math.hypot(g, f) || 1, E = g / b, x = f / b, k = d.x + E * y, M = d.y + x * y, N = h.x - E * u, B = h.y - x * u;
      return `M ${k.toFixed(1)} ${M.toFixed(1)} L ${N.toFixed(1)} ${B.toFixed(1)}`;
    }, o = xo * this._iconScale(), r = (d) => {
      const h = d.x - m.home.x, y = d.y - m.home.y, u = Math.hypot(h, y) || 1;
      return {
        x: m.home.x + h / u * o,
        y: m.home.y + y / u * o
      };
    }, s = this._nodeRadius("pv"), i = this._nodeRadius("grid"), a = this._nodeRadius("battery"), l = this._flowVisibility(), c = [
      {
        key: "pvToHome",
        d: e(m.pv, r(m.pv), s, 2)
      },
      {
        key: "pvToBattery",
        d: e(m.pv, m.battery, s, a)
      },
      {
        key: "pvToGrid",
        d: e(m.pv, m.grid, s, i)
      },
      {
        key: "batteryToHome",
        d: e(m.battery, r(m.battery), a, 2)
      },
      {
        key: "gridToHome",
        d: e(m.grid, r(m.grid), i, 2)
      },
      {
        key: "gridToBattery",
        d: e(m.grid, m.battery, i, a)
      }
    ].filter((d) => l[d.key]);
    return p`
      ${c.map(
      (d) => p`
          <path
            class="line ${t[d.key] ? "active" : ""}"
            d=${d.d}
            style=${`--flow-color: ${this._flowColor(d.key)}`}
          />
        `
    )}
    `;
  }
  // ---------- Solar Panel (PV) ----------
  _renderSolarPanel(t) {
    const e = m.pv.x, o = m.pv.y, r = Tt(this.pvPower, this.i18n), i = `${this.pvTodayKwh !== null ? this.pvTodayKwh.toFixed(2) : "—"} ${this.i18n["unit.kWh"]} ${this.i18n["suffix.today"]}`;
    return p`
      <g
        class="node ${t ? "active" : "idle"}"
        style="--node-accent: ${this.colors.pv}"
      >
        <g transform="translate(${e} ${o})">
          <!-- tilted solar panel -->
          <g transform="rotate(-12)">
            <rect class="panel-body" x="-24" y="-14" width="48" height="28" rx="2" />
            <g class="panel-cells">
              <!-- 3 horizontal cell dividers -->
              <line x1="-24" y1="-4.67" x2="24" y2="-4.67" />
              <line x1="-24" y1="4.67" x2="24" y2="4.67" />
              <!-- 4 vertical cell dividers -->
              <line x1="-12" y1="-14" x2="-12" y2="14" />
              <line x1="0" y1="-14" x2="0" y2="14" />
              <line x1="12" y1="-14" x2="12" y2="14" />
            </g>
          </g>
          <!-- support pole -->
          <line class="panel-pole" x1="0" y1="13" x2="0" y2="22" stroke-width="2.5" />
          <line class="panel-pole" x1="-8" y1="22" x2="8" y2="22" stroke-width="2" />

          <!-- energy sparks rising from the panel surface when generating -->
          ${t ? p`
                <circle class="spark" cx="-10" cy="-10" r="1.5" fill="${this.colors.pv}">
                  <animate attributeName="cy" from="-10" to="-18" dur="1.6s" repeatCount="indefinite" />
                  <animate attributeName="opacity" from="0.85" to="0" dur="1.6s" repeatCount="indefinite" />
                </circle>
                <circle class="spark" cx="5" cy="-10" r="1.5" fill="${this.colors.pv}">
                  <animate attributeName="cy" from="-10" to="-18" dur="2.2s" begin="0.5s" repeatCount="indefinite" />
                  <animate attributeName="opacity" from="0.85" to="0" dur="2.2s" begin="0.5s" repeatCount="indefinite" />
                </circle>
                <circle class="spark" cx="14" cy="-10" r="1.2" fill="${this.colors.pv}">
                  <animate attributeName="cy" from="-10" to="-18" dur="1.9s" begin="1.1s" repeatCount="indefinite" />
                  <animate attributeName="opacity" from="0.85" to="0" dur="1.9s" begin="1.1s" repeatCount="indefinite" />
                </circle>
              ` : v}
        </g>
        <!-- labels above the panel — below would collide with flow lines.
             The stack is anchored at its bottom line (closest to the icon)
             and grows upward with the text scale so lines never overlap. -->
        ${(() => {
      const a = this._stackGap(14);
      return p`
            <text class="node-label" x=${e} y=${o - 24 - 2 * a}>${this.i18n["node.pv"]}</text>
            <text
              class="node-value-lg"
              x=${e}
              y=${o - 24 - a}
              style="fill: ${this.colors.pv}"
            >${r.value} ${r.unit}</text>
            <text
              class="node-total"
              x=${e}
              y=${o - 24}
              style="fill: ${this.colors.pv_secondary}"
            >${i}</text>
          `;
    })()}
      </g>
    `;
  }
  // ---------- Weather icon (near PV node) ----------
  _renderWeather() {
    if (!this.weatherCondition) return v;
    const t = m.pv.x + 48, e = m.pv.y - 4, o = this.cloudCoverage !== null ? `${this.i18n["weather.cloud_cover"]}: ${Math.round(this.cloudCoverage)}%` : "";
    return p`
      <g class="weather-icon" transform="translate(${t} ${e}) scale(1.6)">
        ${this._weatherShape(this.weatherCondition, this.isNight)}
        ${o ? p`<text
              x="-7"
              y="17"
              text-anchor="start"
              font-size="${(5.5 * this._textScale()).toFixed(1)}"
              fill="rgba(255,255,255,0.6)"
              style="font-family: system-ui, sans-serif"
            >${o}</text>` : v}
      </g>
    `;
  }
  /**
   * Returns a small SVG fragment for the given HA weather condition.
   * Icons are hand-drawn ~20×20 px shapes.
   */
  _weatherShape(t, e) {
    const o = p`
      <g>
        <path
          d="M -1,-8 C -8,-6 -8,2 -1,4 C -3.5,2 -3.5,-6 -1,-8 Z"
          fill="#f0e6a0"
          transform="translate(-3, -2)"
        >
          <animate attributeName="opacity" values="0.75;1;0.75" dur="4s" repeatCount="indefinite" />
        </path>
        <!-- twinkling stars -->
        <circle cx="5" cy="-6" r="0.7" fill="#fffde8">
          <animate attributeName="opacity" values="0.3;1;0.3" dur="2.2s" repeatCount="indefinite" />
        </circle>
        <circle cx="7" cy="0" r="0.5" fill="#fffde8">
          <animate attributeName="opacity" values="0.2;0.9;0.2" dur="3.1s" begin="0.7s" repeatCount="indefinite" />
        </circle>
        <circle cx="3" cy="4" r="0.6" fill="#fffde8">
          <animate attributeName="opacity" values="0.4;1;0.4" dur="2.8s" begin="1.3s" repeatCount="indefinite" />
        </circle>
      </g>
    `, r = p`
      <circle cx="-3" cy="-3" r="4" fill="#ffd700" opacity="0.85" />
      <g>
        ${[0, 45, 90, 135, 180, 225, 270, 315].map((s) => {
      const i = s * Math.PI / 180;
      return p`<line
            x1=${-3 + Math.cos(i) * 5.5} y1=${-3 + Math.sin(i) * 5.5}
            x2=${-3 + Math.cos(i) * 8} y2=${-3 + Math.sin(i) * 8}
            stroke="#ffd700" stroke-width="1" stroke-linecap="round" opacity="0.6"
          />`;
    })}
        <animateTransform attributeName="transform" type="rotate"
          from="0 -3 -3" to="360 -3 -3" dur="20s" repeatCount="indefinite" />
      </g>
    `;
    switch (t) {
      case "sunny":
        return e ? p`
            <g>
              <path
                d="M 0,-7 C -8,-5 -8,5 0,7 C -3,5 -3,-5 0,-7 Z"
                fill="#f0e6a0"
              >
                <animate attributeName="opacity" values="0.7;1;0.7" dur="4s" repeatCount="indefinite" />
              </path>
              <circle cx="8" cy="-5" r="0.8" fill="#fffde8">
                <animate attributeName="opacity" values="0.3;1;0.3" dur="2s" repeatCount="indefinite" />
              </circle>
              <circle cx="9" cy="3" r="0.6" fill="#fffde8">
                <animate attributeName="opacity" values="0.2;0.9;0.2" dur="3s" begin="0.8s" repeatCount="indefinite" />
              </circle>
              <circle cx="5" cy="6" r="0.7" fill="#fffde8">
                <animate attributeName="opacity" values="0.4;1;0.4" dur="2.5s" begin="1.5s" repeatCount="indefinite" />
              </circle>
            </g>
          ` : p`
          <circle cx="0" cy="0" r="5" fill="#ffd700" />
          <g>
            ${[0, 45, 90, 135, 180, 225, 270, 315].map((s) => {
          const i = s * Math.PI / 180;
          return p`<line
                x1=${Math.cos(i) * 7} y1=${Math.sin(i) * 7}
                x2=${Math.cos(i) * 10} y2=${Math.sin(i) * 10}
                stroke="#ffd700" stroke-width="1.5" stroke-linecap="round"
              />`;
        })}
            <animateTransform attributeName="transform" type="rotate"
              from="0" to="360" dur="20s" repeatCount="indefinite" />
          </g>
        `;
      case "clear-night":
        return p`
          <g>
            <path
              d="M 0,-7 C -8,-5 -8,5 0,7 C -3,5 -3,-5 0,-7 Z"
              fill="#f0e6a0"
            >
              <animate attributeName="opacity" values="0.7;1;0.7" dur="4s" repeatCount="indefinite" />
            </path>
            <circle cx="8" cy="-5" r="0.8" fill="#fffde8">
              <animate attributeName="opacity" values="0.3;1;0.3" dur="2s" repeatCount="indefinite" />
            </circle>
            <circle cx="9" cy="3" r="0.6" fill="#fffde8">
              <animate attributeName="opacity" values="0.2;0.9;0.2" dur="3s" begin="0.8s" repeatCount="indefinite" />
            </circle>
            <circle cx="5" cy="6" r="0.7" fill="#fffde8">
              <animate attributeName="opacity" values="0.4;1;0.4" dur="2.5s" begin="1.5s" repeatCount="indefinite" />
            </circle>
          </g>
        `;
      case "partlycloudy":
        return p`
          ${e ? o : r}
          <g>
            <ellipse cx="2" cy="1" rx="7" ry="4.5" fill="#b0bdd4" />
            <ellipse cx="-2" cy="-1" rx="5" ry="3.5" fill="#c5d0e2" />
            <animateTransform attributeName="transform" type="translate"
              values="-1,0; 1,0; -1,0" dur="5s" repeatCount="indefinite" />
          </g>
        `;
      case "cloudy":
      case "fog":
        return p`
          <g>
            <ellipse cx="0" cy="0" rx="8" ry="5" fill="#a0aec4" />
            <ellipse cx="-4" cy="-2" rx="5.5" ry="4" fill="#b8c8dc" />
            <animateTransform attributeName="transform" type="translate"
              values="-1,0; 1,0; -1,0" dur="6s" repeatCount="indefinite" />
          </g>
        `;
      case "rainy":
      case "pouring":
        return p`
          <g>
            <ellipse cx="0" cy="-2" rx="8" ry="5" fill="#8a9ab4" />
            <ellipse cx="-4" cy="-4" rx="5.5" ry="3.5" fill="#9eaec5" />
            <animateTransform attributeName="transform" type="translate"
              values="0,0; 1,0; 0,0" dur="5s" repeatCount="indefinite" />
          </g>
          ${[-4, 0, 4].map((s, i) => p`
            <line x1=${s} y1="4" x2=${s - 1.5} y2="9" stroke="#7db8e8" stroke-width="1.2" opacity="0">
              <animate attributeName="opacity" values="0;0.8;0" dur="0.8s"
                begin="${i * 0.25}s" repeatCount="indefinite" />
              <animate attributeName="y1" values="3;8" dur="0.8s"
                begin="${i * 0.25}s" repeatCount="indefinite" />
              <animate attributeName="y2" values="8;13" dur="0.8s"
                begin="${i * 0.25}s" repeatCount="indefinite" />
            </line>
          `)}
        `;
      case "snowy":
      case "snowy-rainy":
        return p`
          <ellipse cx="0" cy="-2" rx="8" ry="5" fill="#a0aec4" />
          ${[-4, 0, 4].map((s, i) => p`
            <circle cx=${s} cy="6" r="1.4" fill="#e2eaf6" opacity="0">
              <animate attributeName="cy" values="5;12" dur="1.8s"
                begin="${i * 0.5}s" repeatCount="indefinite" />
              <animate attributeName="opacity" values="0;0.9;0" dur="1.8s"
                begin="${i * 0.5}s" repeatCount="indefinite" />
            </circle>
          `)}
        `;
      case "lightning":
      case "lightning-rainy":
        return p`
          <ellipse cx="0" cy="-2" rx="8" ry="5" fill="#8090a8" />
          <path d="M 0 2 L -2 5.5 L 1 5.5 L -1 10" fill="none"
            stroke="#ffe066" stroke-width="1.8" stroke-linejoin="round" opacity="0">
            <animate attributeName="opacity" values="0;0;1;0;0;0;1;0;0;0" dur="3s" repeatCount="indefinite" />
          </path>
        `;
      default:
        return p`
          <ellipse cx="0" cy="0" rx="7" ry="4.5" fill="#a0aec4" opacity="0.7" />
        `;
    }
  }
  // ---------- Power tower (Grid) ----------
  _renderGridTower(t) {
    const e = m.grid.x, o = m.grid.y, r = this.gridImportToday !== null ? Kt(this.gridImportToday, this.i18n) : "", s = this.gridExportEnabled && this.gridExportToday !== null ? Kt(this.gridExportToday, this.i18n) : "", i = r ? `↓ ${r}` : "", a = s ? `↑ ${s}` : "";
    return p`
      <g
        class="node ${t ? "active" : "idle"}"
        style="--grid-color: ${this.colors.grid}; --node-accent: ${this.colors.grid}"
      >
        <g class="tower" transform="translate(${e} ${o})">
          <!-- outer legs -->
          <line x1="-14" y1="28" x2="-7" y2="-24" />
          <line x1="14" y1="28" x2="7" y2="-24" />
          <!-- inner cross braces -->
          <line x1="-14" y1="28" x2="7" y2="-24" />
          <line x1="14" y1="28" x2="-7" y2="-24" />
          <!-- crossbars -->
          <line x1="-13" y1="14" x2="13" y2="14" />
          <line x1="-10" y1="-2" x2="10" y2="-2" />
          <line x1="-8" y1="-18" x2="8" y2="-18" />
          <!-- top arms holding power lines -->
          <g class="tower-wires">
            <line x1="-12" y1="-20" x2="-4" y2="-24" />
            <line x1="12" y1="-20" x2="4" y2="-24" />
          </g>
          <!-- Top horizontal wire: static line when idle, running sine when
               active to visualize AC current on the power line. -->
          ${t ? p`
                <defs>
                  <clipPath id="wire-clip-${this._uid}">
                    <rect x="-15" y="-33" width="30" height="10" />
                  </clipPath>
                </defs>
                <g clip-path="url(#wire-clip-${this._uid})">
                  <path
                    fill="none"
                    stroke="var(--grid-color, #ffb454)"
                    stroke-width="2"
                    stroke-linecap="round"
                    filter="drop-shadow(0 0 4px var(--grid-color, #ffb454))"
                    d="M -28 -28 Q -24.5 -31 -21 -28 T -14 -28 T -7 -28 T 0 -28 T 7 -28 T 14 -28 T 21 -28 T 28 -28"
                  >
                    <animateTransform
                      attributeName="transform"
                      type="translate"
                      from="0 0"
                      to="-14 0"
                      dur="0.8s"
                      repeatCount="indefinite"
                    />
                  </path>
                </g>
              ` : p`<line x1="-14" y1="-28" x2="14" y2="-28" />`}
        </g>
        ${(() => {
      const l = this._stackGap(14);
      return p`
            <text class="node-label" x=${e} y=${o + 44}>${this.i18n["node.grid"]}</text>
            ${i ? p`<text class="node-total" x=${e} y=${o + 44 + l} fill="${this.colors.grid_secondary}">${i}</text>` : v}
            ${a ? p`<text class="node-total" x=${e} y=${o + 44 + (i ? 2 : 1) * l} fill="#ff6b6b">${a}</text>` : v}
          `;
    })()}
      </g>
    `;
  }
  // ---------- Battery with liquid fill + sloshing wave animation ----------
  _renderBattery(t, e, o) {
    const r = m.battery.x, s = m.battery.y, i = -30, a = 60, l = i + a, c = 18, d = i + a * (1 - e / 100), h = 1.6, y = 7, u = c * 2, g = (b, E) => {
      let x = `M ${-u} ${b}`, k = !0;
      for (let M = -u; M < u; M += y) {
        const N = M + y / 2, B = b + (k ? -1 : 1) * h * 2 * E;
        x += ` Q ${N} ${B} ${M + y} ${b}`, k = !k;
      }
      return x += ` L ${u} ${l} L ${-u} ${l} Z`, x;
    }, f = So(
      this.batteryChargeToday,
      this.batteryDischargeToday,
      this.i18n
    );
    return p`
      <g
        class="node ${t ? "active" : "idle"}"
        style="--node-accent: ${this.colors.battery}"
      >
        <g transform="translate(${r} ${s})">
          <!-- terminal bump on top -->
          <rect class="battery-terminal" x="-7" y="-34" width="14" height="4" rx="1" />
          <!-- outline body -->
          <rect class="battery-body" x="-18" y="-30" width="36" height="60" rx="5" ry="5" />
          <!-- Two liquid wave layers clipped to the battery body. Each uses
               SMIL <animateTransform> to slide horizontally by one wavelength
               (2 × segLen = 14) so the pattern loops seamlessly. -->
          ${o !== null ? t ? p`
                  <g clip-path="url(#battery-clip-${this._uid})">
                    <!-- back wave (slower, more transparent) -->
                    <g>
                      <path
                        class="liquid-fill"
                        d=${g(d + 1, -1)}
                        fill="url(#soc-grad-${this._uid})"
                        opacity="0.55"
                      />
                      <animateTransform
                        attributeName="transform"
                        type="translate"
                        from="0 0"
                        to="${y * 2} 0"
                        dur="4.6s"
                        repeatCount="indefinite"
                      />
                    </g>
                    <!-- front wave (faster, opaque) -->
                    <g>
                      <path
                        class="liquid-fill"
                        d=${g(d, 1)}
                        fill="url(#soc-grad-${this._uid})"
                      />
                      <animateTransform
                        attributeName="transform"
                        type="translate"
                        from="0 0"
                        to="${-y * 2} 0"
                        dur="3.2s"
                        repeatCount="indefinite"
                      />
                    </g>
                  </g>
                ` : p`
                  <!-- Idle: flat static fill, no wave animation -->
                  <g clip-path="url(#battery-clip-${this._uid})">
                    <rect
                      x="${-c}"
                      y="${d}"
                      width="${c * 2}"
                      height="${l - d}"
                      fill="url(#soc-grad-${this._uid})"
                    />
                  </g>
                ` : v}
          <!-- SoC percentage inside battery body.
               When there's enough liquid to contain the text with padding,
               we place it at the *vertical center of the liquid region*.
               When the liquid is too thin (low SoC) we fall back to just
               above the wave line, in the dark empty area. Fill is a cool
               neutral grey so the same color reads on both dark bg and the
               bright green→red liquid gradient. -->
          ${o !== null ? (() => {
      const b = 7 * this._groupTextScale(), E = d + b + 4, x = l - b - 3, k = E <= x, M = (d + l) / 2, N = Math.max(E, Math.min(x, M)), B = d - 8;
      return p`
                  <text
                    x="0"
                    y=${k ? N : B}
                    text-anchor="middle"
                    dominant-baseline="central"
                    font-size="${(13 * this._groupTextScale()).toFixed(1)}"
                    font-weight="700"
                    fill="#d4d8e0"
                    stroke="rgba(10, 15, 26, 0.92)"
                    stroke-width="2.4"
                    paint-order="stroke fill"
                    style="font-family: system-ui, sans-serif; font-variant-numeric: tabular-nums"
                  >${Math.round(e)}%</text>
                `;
    })() : v}
        </g>
        ${(() => {
      const b = this._stackGap(14), E = Tt(this.batteryPower, this.i18n), x = s + 48 + (this.showBatteryPower ? b : 0);
      return p`
            <text class="node-label" x=${r} y=${s + 48}>${this.i18n["node.battery"]}</text>
            ${this.showBatteryPower ? p`<text class="node-total" x=${r} y=${x} fill="${this.colors.battery}">${E.value} ${E.unit}</text>` : v}
            ${f !== null && f.charge !== null ? p`<text class="node-total" x=${r} y=${x + b} fill="${this.colors.battery}">↑ ${f.charge} ${f.unit}</text>` : v}
            ${f !== null && f.discharge !== null ? p`<text class="node-total" x=${r} y=${x + (f.charge !== null ? 2 : 1) * b} fill="#ff6b6b">↓ ${f.discharge} ${f.unit}</text>` : v}
          `;
    })()}
      </g>
    `;
  }
  // ---------- House with segmented consumption ring ----------
  _renderHouse(t) {
    const e = m.home.x, o = m.home.y, r = 34, s = 2 * Math.PI * r, i = this.homeShares, a = 5e-3, l = i.pv > a, c = i.battery > a, d = i.grid > a, h = [l, c, d].filter(Boolean).length, y = 3, u = h >= 2 ? h : 0, g = s - y * u, f = l ? Math.max(2, g * i.pv) : 0, b = c ? Math.max(2, g * i.battery) : 0, E = d ? Math.max(2, g * i.grid) : 0, x = u > 0 ? y : 0;
    let k = 0;
    const M = k;
    l && (k += f + x);
    const N = k;
    c && (k += b + x);
    const B = k, K = (I, q) => ({
      dasharray: `${Math.max(0, I)} ${Math.max(0, s - I)}`,
      dashoffset: -q
    }), L = K(f, M), W = K(b, N), R = K(E, B), G = Tt(this.loadPower, this.i18n), Z = this.homeTodayKwh !== null ? `${this.homeTodayKwh.toFixed(2)} ${this.i18n["unit.kWh"]} ${this.i18n["suffix.today"]}` : `— ${this.i18n["unit.kWh"]} ${this.i18n["suffix.today"]}`, _ = [];
    if (this.homeSplitTotals) {
      const I = this.homeSplitTotals, q = (yt, pt) => {
        pt !== null && pt > 0 && _.push({ color: yt, value: Kt(pt, this.i18n) });
      };
      q(this.colors.grid, I.grid), q(this.colors.pv, I.pv), q(this.colors.battery, I.battery);
    }
    const A = 55 * Math.max(1, this._groupTextScale()), H = _.length * A, j = e - H / 2, et = this._stackGap(16), X = this._stackGap(12), P = this._stackGap(8), U = o + 50, V = U + et, J = V + X, nt = J + P;
    return p`
      <g
        class="node ${t ? "active" : "idle"}"
        style="--home-color: ${this.colors.home}; --node-accent: ${this.colors.home}"
      >
        <!-- Ring background + gapped segments -->
        <g transform="translate(${e} ${o}) rotate(-90)">
          <circle class="home-ring-bg" r=${r} />
          ${l ? p`<circle class="home-ring-seg pv" r=${r}
                stroke-dasharray=${L.dasharray}
                stroke-dashoffset=${L.dashoffset} />` : v}
          ${c ? p`<circle class="home-ring-seg battery" r=${r}
                stroke-dasharray=${W.dasharray}
                stroke-dashoffset=${W.dashoffset} />` : v}
          ${d ? p`<circle class="home-ring-seg grid" r=${r}
                stroke-dasharray=${R.dasharray}
                stroke-dashoffset=${R.dashoffset} />` : v}
        </g>
        <!-- House icon inside the ring -->
        <g transform="translate(${e} ${o - 2})">
          <path
            class="house"
            d="M -18 2 L 0 -16 L 18 2 L 18 16 L 6 16 L 6 4 L -6 4 L -6 16 L -18 16 Z"
          />
        </g>
        <!-- Sub-info stack below the ring, tight like other nodes -->
        <text class="node-label" x=${e} y=${U}>${this.i18n["node.home"]}</text>
        <text
          class="node-value-lg"
          x=${e}
          y=${V}
          style="fill: ${this.colors.home}"
        >${G.value} ${G.unit}</text>
        <text
          class="node-total"
          x=${e}
          y=${J}
          style="fill: ${this.colors.home_secondary}"
        >${Z}</text>
        <!-- Legend: colored squares + kWh values -->
        ${_.map(
      (I, q) => p`
            <rect
              x=${j + q * A}
              y=${nt}
              width="8"
              height="8"
              rx="1.5"
              fill=${I.color}
            />
            <text
              x=${j + q * A + 12}
              y=${nt + 8}
              font-size="${(9 * this._groupTextScale()).toFixed(1)}"
              fill="rgba(255,255,255,0.65)"
              style="font-family: system-ui, sans-serif; font-variant-numeric: tabular-nums"
            >${I.value}</text>
          `
    )}
      </g>
    `;
  }
}
T([
  w({ attribute: !1 })
], $.prototype, "i18n");
T([
  w({ attribute: !1 })
], $.prototype, "colors");
T([
  w({ type: Number })
], $.prototype, "pvPower");
T([
  w({ type: Number })
], $.prototype, "loadPower");
T([
  w({ type: Number })
], $.prototype, "batteryPower");
T([
  w({ type: Boolean })
], $.prototype, "showBatteryPower");
T([
  w({ type: Number })
], $.prototype, "gridPower");
T([
  w({ type: Number })
], $.prototype, "batterySoc");
T([
  w({ attribute: !1 })
], $.prototype, "flows");
T([
  w({ attribute: !1 })
], $.prototype, "homeShares");
T([
  w({ type: Number })
], $.prototype, "pvTodayKwh");
T([
  w({ type: Number })
], $.prototype, "homeTodayKwh");
T([
  w({ attribute: !1 })
], $.prototype, "homeSplitTotals");
T([
  w({ type: Number })
], $.prototype, "batteryChargeToday");
T([
  w({ type: Number })
], $.prototype, "batteryDischargeToday");
T([
  w({ type: Number })
], $.prototype, "gridVoltage");
T([
  w({ type: Number })
], $.prototype, "gridFrequency");
T([
  w({ type: Number })
], $.prototype, "gridImportToday");
T([
  w({ type: Number })
], $.prototype, "gridExportToday");
T([
  w({ type: Boolean })
], $.prototype, "gridExportEnabled");
T([
  w({ type: String })
], $.prototype, "weatherCondition");
T([
  w({ type: Number })
], $.prototype, "cloudCoverage");
T([
  w({ type: Boolean })
], $.prototype, "isNight");
T([
  w({ type: Boolean })
], $.prototype, "showPv");
T([
  w({ type: Boolean })
], $.prototype, "showGrid");
T([
  w({ type: Boolean })
], $.prototype, "showBattery");
T([
  w({ type: Number })
], $.prototype, "iconScale");
T([
  w({ type: Number })
], $.prototype, "textScale");
Bt("eybond-power-flow", $);
function Kt(n, t) {
  return !Number.isFinite(n) || n <= 0 ? "" : n >= 1 ? `${n.toFixed(1)} ${t["unit.kWh"]}` : `${Math.round(n * 1e3)} ${t["unit.Wh"]}`;
}
function So(n, t, e) {
  const o = n ?? 0, r = t ?? 0;
  if (o <= 0 && r <= 0) return null;
  const i = Math.max(o, r) >= 1, a = i ? e["unit.kWh"] : e["unit.Wh"], l = (c) => i ? c.toFixed(1) : Math.round(c * 1e3).toString();
  return {
    charge: o > 0 ? l(o) : null,
    discharge: r > 0 ? l(r) : null,
    both: o > 0 && r > 0,
    unit: a
  };
}
var ko = Object.defineProperty, F = (n, t, e, o) => {
  for (var r = void 0, s = n.length - 1, i; s >= 0; s--)
    (i = n[s]) && (r = i(t, e, r) || r);
  return r && ko(t, e, r), r;
};
const O = 360, rt = 160, S = { top: 16, right: 44, bottom: 22, left: 44 }, St = O - S.left - S.right, at = rt - S.top - S.bottom;
class D extends tt {
  constructor() {
    super(...arguments), this.node = "home", this.colors = wt, this.hiddenNodes = [], this.textScale = 1, this._series = [], this._loading = !1, this._cursorT = null, this._viewStart = 0, this._viewEnd = -1, this._dateOffset = 0, this._lastFetchKey = "", this._fetchGen = 0, this._pinchStartDist = 0, this._pinchStartRange = 0, this._pinchStartCenter = 0, this._gestureActive = !1, this._bounceAnim = null;
  }
  static {
    this.styles = At`
    :host {
      display: block;
    }

    .chart-header {
      display: flex;
      align-items: center;
      justify-content: center;
      gap: 8px;
      padding: 4px 8px 6px;
    }

    .nav-btn {
      background: none;
      border: 1px solid rgba(255, 255, 255, 0.15);
      border-radius: 6px;
      color: rgba(255, 255, 255, 0.6);
      font-size: calc(14px * var(--elc-text-scale, 1));
      padding: 2px 8px;
      cursor: pointer;
      font-family: system-ui, sans-serif;
      transition: all 0.15s ease;
    }

    .nav-btn:hover {
      border-color: rgba(255, 255, 255, 0.35);
      color: #fff;
    }

    .nav-btn:disabled {
      opacity: 0.25;
      cursor: default;
    }

    .date-input {
      font-size: calc(11px * var(--elc-text-scale, 1));
      color: rgba(255, 255, 255, 0.7);
      background: transparent;
      border: 1px solid rgba(255, 255, 255, 0.15);
      border-radius: 6px;
      padding: 2px 8px;
      font-family: system-ui, sans-serif;
      font-variant-numeric: tabular-nums;
      text-align: center;
      cursor: pointer;
      color-scheme: dark;
      min-width: 90px;
    }

    .date-input::-webkit-calendar-picker-indicator {
      filter: invert(0.7);
      cursor: pointer;
    }

    .chart-tabs {
      display: flex;
      gap: 6px;
      padding: 0 8px 8px;
      justify-content: center;
    }

    .tab {
      font-size: calc(11px * var(--elc-text-scale, 1));
      font-weight: 600;
      letter-spacing: 0.06em;
      text-transform: uppercase;
      padding: 4px 12px;
      border-radius: 8px;
      border: 1px solid rgba(255, 255, 255, 0.1);
      background: transparent;
      color: rgba(255, 255, 255, 0.5);
      cursor: pointer;
      transition: all 0.2s ease;
      font-family: -apple-system, system-ui, sans-serif;
    }

    .tab:hover {
      border-color: rgba(255, 255, 255, 0.25);
      color: rgba(255, 255, 255, 0.8);
    }

    .tab.active {
      border-color: var(--tab-accent, #fff);
      color: var(--tab-accent, #fff);
      background: rgba(255, 255, 255, 0.04);
    }

    .chart-container {
      padding: 4px 4px 4px;
      position: relative;
    }

    svg.chart-svg {
      width: 100%;
      height: auto;
      display: block;
      touch-action: none;
    }

    .axis-label {
      font-size: calc(7.5px * var(--elc-text-scale, 1));
      fill: rgba(255, 255, 255, 0.4);
      font-family: system-ui, sans-serif;
      font-variant-numeric: tabular-nums;
    }

    .axis-unit {
      font-size: calc(7px * var(--elc-text-scale, 1));
      fill: rgba(255, 255, 255, 0.3);
      font-family: system-ui, sans-serif;
    }

    .grid-line {
      stroke: rgba(255, 255, 255, 0.06);
      stroke-width: 0.5;
    }

    .zero-line {
      stroke: rgba(255, 255, 255, 0.18);
      stroke-width: 0.7;
      stroke-dasharray: 3 2;
    }

    .data-line {
      fill: none;
      stroke-width: 1.5;
      stroke-linejoin: round;
      stroke-linecap: round;
    }

    .data-line.dashed {
      stroke-dasharray: 4 3;
      stroke-width: 1.2;
    }

    .cursor-line {
      stroke: rgba(255, 255, 255, 0.35);
      stroke-width: 0.5;
      stroke-dasharray: 2 2;
    }

    .cursor-dot {
      stroke-width: 1.5;
    }

    .cursor-label {
      font-size: calc(8px * var(--elc-text-scale, 1));
      fill: #fff;
      font-family: system-ui, sans-serif;
      font-variant-numeric: tabular-nums;
    }

    .cursor-bg {
      fill: rgba(10, 15, 26, 0.88);
      rx: 3;
    }

    .loading {
      text-anchor: middle;
      font-size: calc(10px * var(--elc-text-scale, 1));
      fill: rgba(255, 255, 255, 0.4);
      font-family: system-ui, sans-serif;
    }
  `;
  }
  _textScale() {
    const t = this.textScale;
    return !Number.isFinite(t) || t <= 0 ? 1 : Math.min(1.6, Math.max(0.8, t));
  }
  willUpdate(t) {
    if (this.style.setProperty("--elc-text-scale", String(this._textScale())), !this.hass || !this.entities) return;
    const e = this._entitiesForNode(), o = `${this.node}:${this._dateOffset}:${e.map((r) => r.id).join(",")}`;
    o !== this._lastFetchKey && (this._lastFetchKey = o, this._viewStart = 0, this._viewEnd = -1, this._cursorT = null, this._fetchAllHistory(e));
  }
  updated() {
    const t = this.renderRoot.querySelector(
      "svg.chart-svg"
    );
    t && !t.__wb && (t.addEventListener(
      "wheel",
      (e) => this._onWheel(e),
      { passive: !1 }
    ), t.__wb = !0);
  }
  render() {
    const t = [
      { id: "home", label: this.i18n["node.home"], accent: this._accentForNode("home") },
      { id: "pv", label: this.i18n["node.pv"], accent: this._accentForNode("pv") },
      {
        id: "battery",
        label: this.i18n["node.battery"],
        accent: this._accentForNode("battery")
      },
      { id: "grid", label: this.i18n["node.grid"], accent: this._accentForNode("grid") }
    ].filter((e) => !this.hiddenNodes.includes(e.id));
    return z`
      <div class="chart-tabs">
        ${t.map(
      (e) => z`
            <button
              class="tab ${this.node === e.id ? "active" : ""}"
              style="--tab-accent: ${e.accent}"
              @click=${() => this._selectNode(e.id)}
            >
              ${e.label}
            </button>
          `
    )}
      </div>
      <div class="chart-header">
        <button class="nav-btn" @click=${this._prevDay}>←</button>
        <input
          class="date-input"
          type="date"
          .value=${this._isoDate()}
          max=${this._isoDate(0)}
          @change=${this._onDatePicked}
        />
        <button
          class="nav-btn"
          ?disabled=${this._dateOffset >= 0}
          @click=${this._nextDay}
        >→</button>
      </div>
      <div class="chart-container">${this._renderChart()}</div>
    `;
  }
  // ---- Chart rendering ----
  _renderChart() {
    if (this._loading)
      return z`
        <svg class="chart-svg" viewBox="0 0 ${O} ${rt}">
          <text class="loading" x=${O / 2} y=${rt / 2}>
            ${this.i18n.loading}
          </text>
        </svg>
      `;
    if (!this._series.length || !this._series.some((_) => _.data.length))
      return z`
        <svg class="chart-svg" viewBox="0 0 ${O} ${rt}">
          <text class="loading" x=${O / 2} y=${rt / 2}>—</text>
        </svg>
      `;
    const t = this._dateOffset === 0, e = /* @__PURE__ */ new Date(), o = t ? e.getHours() * 60 + e.getMinutes() : 1440, r = this._viewStart, s = this._viewEnd < 0 ? Math.max(o, 60) : this._viewEnd, i = s - r || 1, a = this._series.filter((_) => _.axis === "left"), l = this._series.filter((_) => _.axis === "right"), c = this._yRange(a), d = this._yRange(l), h = (_) => S.left + (_ - r) / i * St, y = (_) => S.top + at - (_ - c.min) / (c.range || 1) * at, u = (_) => S.top + at - (_ - d.min) / (d.range || 1) * at, f = [5, 10, 15, 30, 60, 120, 240, 360, 480, 720].find((_) => Math.floor(i / _) <= 6) ?? 720, b = Math.ceil(r / f) * f, E = [];
    for (let _ = b; _ <= s; _ += f) {
      const A = Math.floor(_ / 60), H = Math.round(_ % 60);
      E.push({
        x: h(_),
        label: f < 60 ? `${A}:${String(H).padStart(2, "0")}` : `${A}:00`
      });
    }
    const x = 4, k = this._yLabels(c, x, y), M = l.length ? this._yLabels(d, x, u) : [], N = this.i18n["unit.W"], B = l.some((_) => _.isPercent) ? "%" : this.i18n["unit.kWh"], K = a[0]?.color ?? "rgba(255,255,255,0.4)", L = l[0]?.color ?? "rgba(255,255,255,0.4)", W = c.min < 0 && c.max > 0, R = W ? y(0) : null, G = this._cursorT, Z = G !== null ? h(G) : null;
    return z`
      <svg
        class="chart-svg"
        viewBox="0 0 ${O} ${rt}"
        @pointerdown=${this._onPointerDown}
        @pointermove=${this._onPointerMove}
        @pointerleave=${this._onPointerLeave}
        @touchstart=${this._onTouchStart}
        @touchmove=${this._onTouchMove}
        @touchend=${this._onTouchEnd}
      >
        <!-- Left Y grid + labels -->
        ${k.map(
      (_) => p`
            <line class="grid-line"
              x1=${S.left} y1=${_.y}
              x2=${O - S.right} y2=${_.y} />
            <text class="axis-label" x=${S.left - 4} y=${_.y + 3}
              text-anchor="end" style="fill: ${K}; opacity: 0.6">${_.label}</text>
          `
    )}
        <text class="axis-unit" x=${S.left} y=${S.top - 6}
          text-anchor="middle" style="fill: ${K}; opacity: 0.5">${N}</text>

        <!-- Right Y labels (colored to match right series) -->
        ${M.map(
      (_) => p`
            <text class="axis-label" x=${O - S.right + 4} y=${_.y + 3}
              text-anchor="start" style="fill: ${L}; opacity: 0.6">${_.label}</text>
          `
    )}
        ${l.length ? p`<text class="axis-unit" x=${O - S.right} y=${S.top - 6}
              text-anchor="middle" style="fill: ${L}; opacity: 0.5">${B}</text>` : v}

        <!-- Zero line -->
        ${R !== null ? p`<line class="zero-line"
              x1=${S.left} y1=${R}
              x2=${O - S.right} y2=${R} />` : v}

        <!-- Time labels -->
        ${E.map(
      (_) => p`
            <text class="axis-label" x=${_.x} y=${rt - 4}
              text-anchor="middle">${_.label}</text>
          `
    )}

        <!-- Clip plot area -->
        <defs>
          <clipPath id="plot-clip">
            <rect x=${S.left} y=${S.top}
              width=${St} height=${at} />
          </clipPath>
        </defs>

        <!-- Data lines -->
        <g clip-path="url(#plot-clip)">
          ${this._series.map((_) => {
      const A = _.axis === "left" ? y : u, H = this._visiblePoints(
        _.data,
        r,
        s
      );
      if (!H.length) return v;
      const j = H.map(
        (U) => `${h(U.t).toFixed(1)},${A(U.v).toFixed(1)}`
      ).join(" "), et = !_.dashed && _.axis === "left", X = y(W ? 0 : c.min), P = et ? `${h(H[0].t).toFixed(1)},${X.toFixed(1)} ${j} ${h(H[H.length - 1].t).toFixed(1)},${X.toFixed(1)}` : "";
      return p`
              ${P ? p`<polygon points=${P} fill=${_.color} opacity="0.06" />` : v}
              <polyline
                class="data-line ${_.dashed ? "dashed" : ""}"
                points=${j}
                stroke=${_.color}
                style="filter: drop-shadow(0 0 3px ${_.color})"
              />
            `;
    })}
        </g>

        <!-- Cursor -->
        ${Z !== null && G !== null ? this._renderCursor(G, Z, y, u) : v}
      </svg>
    `;
  }
  _renderCursor(t, e, o, r) {
    if (e < S.left || e > O - S.right) return v;
    const s = Math.floor(t / 60), i = Math.round(t % 60), a = `${s}:${String(i).padStart(2, "0")}`, l = [];
    for (const f of this._series) {
      const b = this._nearestPoint(f.data, t);
      if (!b) continue;
      const x = (f.axis === "left" ? o : r)(b.v);
      let k;
      if (f.isPercent)
        k = `${Math.round(b.v)}%`;
      else if (f.axis === "left")
        k = Math.abs(b.v) >= 1e3 ? `${(b.v / 1e3).toFixed(2)} ${this.i18n["unit.kW"]}` : `${Math.round(b.v)} ${this.i18n["unit.W"]}`;
      else {
        const M = Math.abs(b.v) < 0.1 ? 3 : (Math.abs(b.v) < 1, 2);
        k = `${b.v.toFixed(M)} ${this.i18n["unit.kWh"]}`;
      }
      l.push({ y: x, color: f.color, label: k });
    }
    const c = this._textScale(), d = S.top + 4, h = 11 * c, y = 14 * c + l.length * h, u = 76 * c, g = Math.min(e + 6, O - S.right - u);
    return p`
      <line class="cursor-line"
        x1=${e} y1=${S.top} x2=${e} y2=${S.top + at} />
      ${l.map(
      (f) => p`
          <circle class="cursor-dot" cx=${e} cy=${f.y} r="3"
            fill=${f.color} stroke="#0b1220" />
        `
    )}
      <rect class="cursor-bg" x=${g} y=${d}
        width=${u} height=${y} />
      <text class="cursor-label" x=${g + 4} y=${d + 10 * c}>
        ${a}
      </text>
      ${l.map(
      (f, b) => p`
          <text class="cursor-label" x=${g + 4}
            y=${d + 10 * c + (b + 1) * h}
            fill=${f.color}>${f.label}</text>
        `
    )}
    `;
  }
  // ---- Y-axis helpers ----
  _yRange(t) {
    let e = 1 / 0, o = -1 / 0;
    for (const s of t)
      for (const i of s.data)
        i.v < e && (e = i.v), i.v > o && (o = i.v);
    Number.isFinite(e) || (e = 0, o = 1);
    const r = o - e || 1;
    return {
      min: e - r * 0.05,
      max: o + r * 0.05,
      range: r * 1.1
    };
  }
  /**
   * Generate "nice" Y-axis tick values — round multiples of 1, 2, 5, 10, 20,
   * 50, 100, 200, 500, 1000, etc. so the axis reads e.g. 0, 100, 200, 300
   * instead of 0, 259, 539, 819.
   */
  _yLabels(t, e, o) {
    const r = t.range / e, s = this._niceStep(r), i = Math.floor(t.min / s) * s, a = Math.ceil(t.max / s) * s, l = s >= 1 ? 0 : s >= 0.1 ? 1 : s >= 0.01 ? 2 : 3, c = [];
    for (let d = i; d <= a + s * 0.01; d += s) {
      const h = Math.abs(d) >= 1e3 ? `${(d / 1e3).toFixed(1)}k` : d.toFixed(l);
      c.push({ y: o(d), label: h });
    }
    return c;
  }
  /** Round a raw step to the nearest "nice" number: 1, 2, 5, 10, 20, 50, ... */
  _niceStep(t) {
    if (t <= 0) return 1;
    const e = Math.floor(Math.log10(t)), o = Math.pow(10, e), r = t / o;
    return r <= 1.5 ? o : r <= 3.5 ? o * 2 : r <= 7.5 ? o * 5 : o * 10;
  }
  /**
   * Extract the visible portion of a data series for the current viewport,
   * interpolating values at the left and right edges so the line always
   * extends to the full viewport width — even when no raw data points fall
   * inside the visible range (e.g. battery SoC with infrequent updates).
   */
  _visiblePoints(t, e, o) {
    if (!t.length) return [];
    let r = -1, s = t.length;
    for (let a = 0; a < t.length; a++)
      t[a].t < e && (r = a), t[a].t > o && s === t.length && (s = a);
    const i = t.filter((a) => a.t >= e && a.t <= o);
    if (r >= 0 && (i.length === 0 || i[0].t > e)) {
      const a = t[r], l = t[r + 1];
      if (l) {
        const c = (e - a.t) / (l.t - a.t);
        i.unshift({ t: e, v: a.v + (l.v - a.v) * c });
      } else
        i.unshift({ t: e, v: a.v });
    }
    if (s < t.length && (i.length === 0 || i[i.length - 1].t < o)) {
      const a = t[s], l = t[s - 1];
      if (l) {
        const c = (o - l.t) / (a.t - l.t);
        i.push({ t: o, v: l.v + (a.v - l.v) * c });
      } else
        i.push({ t: o, v: a.v });
    }
    if (i.length === 0 && t.length > 0) {
      const a = r >= 0 ? t[r] : t[0];
      i.push({ t: e, v: a.v }, { t: o, v: a.v });
    }
    return i;
  }
  _nearestPoint(t, e) {
    if (!t.length) return null;
    let o = t[0], r = Math.abs(t[0].t - e);
    for (let s = 1; s < t.length; s++) {
      const i = Math.abs(t[s].t - e);
      i < r && (o = t[s], r = i);
    }
    return r < 30 ? o : null;
  }
  // ---- Interaction ----
  _svgToTime(t) {
    const o = t.currentTarget.getBoundingClientRect(), r = O / o.width, s = (t.clientX - o.left) * r, i = this._dateOffset === 0, a = /* @__PURE__ */ new Date(), l = i ? a.getHours() * 60 + a.getMinutes() : 1440, d = (this._viewEnd < 0 ? Math.max(l, 60) : this._viewEnd) - this._viewStart || 1;
    return (s - S.left) / St * d + this._viewStart;
  }
  _onPointerDown(t) {
    if (this._gestureActive) return;
    const e = this._svgToTime(t);
    this._cursorT = Math.max(this._viewStart, e);
  }
  _onPointerMove(t) {
    if (this._gestureActive || t.pointerType === "touch" && !t.isPrimary) return;
    const e = this._svgToTime(t);
    this._cursorT = Math.max(this._viewStart, e);
  }
  _onPointerLeave() {
    this._gestureActive || (this._cursorT = null);
  }
  _onWheel(t) {
    t.preventDefault(), t.stopPropagation(), this._cursorT = null;
    const e = this._dateOffset === 0, o = /* @__PURE__ */ new Date(), r = e ? o.getHours() * 60 + o.getMinutes() : 1440, i = (this._viewEnd < 0 ? Math.max(r, 60) : this._viewEnd) - this._viewStart, a = t.deltaY > 0 ? 1.25 : 0.8, l = Math.max(30, Math.min(1440, i * a)), c = this._cursorT !== null ? this._cursorT : this._viewStart + i / 2, d = i > 0 ? (c - this._viewStart) / i : 0.5;
    let h = c - l * d, y = h + l;
    h < 0 && (h = 0, y = l), y > r && (y = r, h = Math.max(0, y - l)), this._viewStart = h, this._viewEnd = y;
  }
  // ---- Pinch-to-zoom + two-finger pan ----
  _getMaxTime() {
    if (!(this._dateOffset === 0)) return 1440;
    const e = /* @__PURE__ */ new Date();
    return Math.max(e.getHours() * 60 + e.getMinutes(), 60);
  }
  _touchDist(t) {
    const e = t.touches, o = e[1].clientX - e[0].clientX, r = e[1].clientY - e[0].clientY;
    return Math.hypot(o, r);
  }
  _touchCenterTime(t) {
    const o = t.currentTarget.getBoundingClientRect(), r = O / o.width, s = ((t.touches[0].clientX + t.touches[1].clientX) / 2 - o.left) * r, a = (this._viewEnd < 0 ? this._getMaxTime() : this._viewEnd) - this._viewStart || 1;
    return (s - S.left) / St * a + this._viewStart;
  }
  _onTouchStart(t) {
    t.touches.length === 2 && (t.preventDefault(), this._gestureActive = !0, this._cursorT = null, this._pinchStartDist = this._touchDist(t), this._pinchStartRange = (this._viewEnd < 0 ? this._getMaxTime() : this._viewEnd) - this._viewStart, this._pinchStartCenter = this._touchCenterTime(t));
  }
  _onTouchMove(t) {
    if (t.touches.length === 2) {
      t.preventDefault();
      const e = this._touchDist(t), o = this._getMaxTime();
      if (this._pinchStartDist > 0) {
        const r = this._pinchStartDist / e, s = 30;
        let i = Math.min(o, this._pinchStartRange * r);
        if (i < s) {
          const u = s - i;
          i = s - Math.min(u * 0.3, 20);
        }
        const a = this._pinchStartCenter, l = this._pinchStartRange > 0 ? (a - this._viewStart) / this._pinchStartRange : 0.5;
        let c = a - i * l, d = c + i;
        const h = this._touchCenterTime(t), y = this._pinchStartCenter - h;
        c += y, d += y, c < 0 && (d -= c, c = 0), d > o && (c -= d - o, d = o, c = Math.max(0, c)), this._viewStart = c, this._viewEnd = d, this.requestUpdate();
      }
    }
  }
  _onTouchEnd(t) {
    if (t.touches.length < 2) {
      const e = this._pinchStartDist > 0;
      this._pinchStartDist = 0, this._gestureActive = !1, e && (this._viewEnd < 0 ? this._getMaxTime() : this._viewEnd) - this._viewStart < 30 && this._snapToMinRange();
    }
  }
  /** Animate snap-back to minimum zoom range (30 min). */
  _snapToMinRange() {
    this._bounceAnim !== null && cancelAnimationFrame(this._bounceAnim);
    const t = () => {
      if (this._viewEnd - this._viewStart >= 29.5) {
        this._bounceAnim = null;
        return;
      }
      const o = (this._viewStart + this._viewEnd) / 2, r = Math.max(0, o - 15), s = r + 30;
      this._viewStart += (r - this._viewStart) * 0.25, this._viewEnd += (s - this._viewEnd) * 0.25, this.requestUpdate(), this._bounceAnim = requestAnimationFrame(t);
    };
    t();
  }
  // ---- Day navigation ----
  _prevDay() {
    this._dateOffset--, this._lastFetchKey = "";
  }
  _nextDay() {
    this._dateOffset < 0 && (this._dateOffset++, this._lastFetchKey = "");
  }
  /** ISO date string (YYYY-MM-DD) for the input[type=date] value. */
  _isoDate(t) {
    const e = /* @__PURE__ */ new Date();
    return e.setDate(e.getDate() + (t ?? this._dateOffset)), e.toISOString().slice(0, 10);
  }
  _onDatePicked(t) {
    const e = t.target, o = /* @__PURE__ */ new Date(e.value + "T00:00:00"), r = /* @__PURE__ */ new Date();
    r.setHours(0, 0, 0, 0);
    const s = Math.round(
      (o.getTime() - r.getTime()) / 864e5
    );
    s <= 0 && (this._dateOffset = s, this._lastFetchKey = "");
  }
  // ---- Entity mapping ----
  _entitiesForNode() {
    if (!this.entities) return [];
    const t = this._accentForNode(this.node), e = this._secondaryAccentForNode(this.node), o = this.i18n["unit.W"], r = this.i18n["unit.kWh"];
    switch (this.node) {
      case "pv":
        return [
          { id: this.entities.pv_power, color: t, label: o, axis: "left" },
          {
            id: this.entities.pv_energy_today,
            color: e,
            label: r,
            axis: "right",
            dashed: !0
          }
        ];
      case "home":
        return [
          { id: this.entities.output_power, color: t, label: o, axis: "left" },
          {
            id: this.entities.load_energy_today,
            color: e,
            label: r,
            axis: "right",
            dashed: !0
          }
        ];
      case "battery":
        return [
          { id: this.entities.battery_power, color: t, label: o, axis: "left" },
          {
            id: this.entities.battery_percent,
            color: e,
            label: "%",
            axis: "right",
            dashed: !0,
            isPercent: !0
          }
        ];
      case "grid":
        return [
          { id: this.entities.grid_power, color: t, label: o, axis: "left" },
          {
            id: this.entities.grid_import_energy_today,
            color: e,
            label: `↓ ${r}`,
            axis: "right",
            dashed: !0
          },
          ...this.entities.grid_export_energy_today ? [
            {
              id: this.entities.grid_export_energy_today,
              color: "#ff6b6b",
              label: `↑ ${r}`,
              axis: "right",
              dashed: !0
            }
          ] : []
        ];
      default:
        return [];
    }
  }
  _accentForNode(t) {
    return t === "pv" ? this.colors.pv : t === "home" ? this.colors.home : t === "battery" ? this.colors.battery : t === "grid" ? this.colors.grid : "#fff";
  }
  _secondaryAccentForNode(t) {
    return t === "pv" ? this.colors.pv_secondary : t === "home" ? this.colors.home_secondary : t === "battery" ? this.colors.battery_secondary : t === "grid" ? this.colors.grid_secondary : "#fff";
  }
  // ---- Data fetching ----
  _selectNode(t) {
    this.dispatchEvent(
      new CustomEvent("node-click", {
        detail: { node: t },
        bubbles: !0,
        composed: !0
      })
    );
  }
  _historySamples(t, e) {
    return t.map((o) => {
      if (o.s === null) return null;
      const r = Number(o.s);
      return Number.isFinite(r) ? {
        t: (o.lu * 1e3 - e) / 6e4,
        v: r
      } : null;
    }).filter((o) => o !== null);
  }
  async _fetchAllHistory(t) {
    const e = ++this._fetchGen;
    this._loading = !0, this._series = [];
    try {
      const o = /* @__PURE__ */ new Date();
      o.setDate(o.getDate() + this._dateOffset);
      const r = new Date(o);
      r.setHours(0, 0, 0, 0);
      const s = r.getTime(), i = new Date(s), a = this._dateOffset === 0 ? /* @__PURE__ */ new Date() : new Date(s + 864e5), l = t.filter((y) => y.id);
      if (!l.length) {
        this._loading = !1;
        return;
      }
      const c = l.map((y) => y.id), d = await this.hass.callWS({
        type: "history/history_during_period",
        start_time: i.toISOString(),
        end_time: a.toISOString(),
        entity_ids: c,
        minimal_response: !0,
        significant_changes_only: !1,
        no_attributes: !0
      });
      if (e !== this._fetchGen) return;
      const h = this._dateOffset === 0 ? (/* @__PURE__ */ new Date()).getHours() * 60 + (/* @__PURE__ */ new Date()).getMinutes() : 1440;
      this._series = l.map((y) => {
        const u = d?.[y.id] || [];
        let g = this._historySamples(u, s);
        if (g.length >= 2 && g[0].t <= 0 && g[1].v < g[0].v * 0.5 && (g = g.slice(1)), g.length > 0) {
          const f = g[g.length - 1];
          f.t < h - 1 && g.push({ t: h, v: f.v });
        }
        return {
          data: g,
          color: y.color,
          label: y.label,
          axis: y.axis,
          dashed: y.dashed,
          isPercent: y.isPercent
        };
      });
    } catch (o) {
      console.warn("[eybond-local-card] history fetch failed", o), this._series = [];
    } finally {
      this._loading = !1;
    }
  }
}
F([
  w({ attribute: !1 })
], D.prototype, "hass");
F([
  w({ type: String })
], D.prototype, "node");
F([
  w({ attribute: !1 })
], D.prototype, "entities");
F([
  w({ attribute: !1 })
], D.prototype, "i18n");
F([
  w({ attribute: !1 })
], D.prototype, "colors");
F([
  w({ attribute: !1 })
], D.prototype, "hiddenNodes");
F([
  w({ type: Number })
], D.prototype, "textScale");
F([
  Y()
], D.prototype, "_series");
F([
  Y()
], D.prototype, "_loading");
F([
  Y()
], D.prototype, "_cursorT");
F([
  Y()
], D.prototype, "_viewStart");
F([
  Y()
], D.prototype, "_viewEnd");
F([
  Y()
], D.prototype, "_dateOffset");
Bt("eybond-chart-panel", D);
var Co = Object.defineProperty, be = (n, t, e, o) => {
  for (var r = void 0, s = n.length - 1, i; s >= 0; s--)
    (i = n[s]) && (r = i(t, e, r) || r);
  return r && Co(t, e, r), r;
};
const Rt = [
  {
    formKey: "color_pv",
    colorKey: "pv",
    label: "PV current power color (optional)"
  },
  {
    formKey: "color_pv_secondary",
    colorKey: "pv_secondary",
    label: "PV daily generation color (optional)"
  },
  {
    formKey: "color_home",
    colorKey: "home",
    label: "Home current power color (optional)"
  },
  {
    formKey: "color_home_secondary",
    colorKey: "home_secondary",
    label: "Home daily energy color (optional)"
  },
  {
    formKey: "color_battery",
    colorKey: "battery",
    label: "Battery primary color (optional)"
  },
  {
    formKey: "color_battery_secondary",
    colorKey: "battery_secondary",
    label: "Battery secondary chart color (optional)"
  },
  {
    formKey: "color_grid",
    colorKey: "grid",
    label: "Grid live power color (optional)"
  },
  {
    formKey: "color_grid_secondary",
    colorKey: "grid_secondary",
    label: "Grid daily import color (optional)"
  }
], Ft = [
  {
    formKey: "override_pv_power",
    overrideKey: "pv_power",
    label: "PV power entity (optional)"
  },
  {
    formKey: "override_output_power",
    overrideKey: "output_power",
    label: "Load power entity (optional)"
  },
  {
    formKey: "override_battery_percent",
    overrideKey: "battery_percent",
    label: "Battery SoC entity (optional)"
  },
  {
    formKey: "override_battery_voltage",
    overrideKey: "battery_voltage",
    label: "Battery voltage entity (optional)"
  },
  {
    formKey: "override_battery_power",
    overrideKey: "battery_power",
    label: "Battery power entity (optional)"
  },
  {
    formKey: "override_grid_power",
    overrideKey: "grid_power",
    label: "Grid power entity (optional)"
  },
  {
    formKey: "override_grid_voltage",
    overrideKey: "grid_voltage",
    label: "Grid voltage entity (optional)"
  },
  {
    formKey: "override_grid_frequency",
    overrideKey: "grid_frequency",
    label: "Grid frequency entity (optional)"
  },
  {
    formKey: "override_pv_energy_today",
    overrideKey: "pv_energy_today",
    label: "PV daily energy entity (optional)"
  },
  {
    formKey: "override_load_energy_today",
    overrideKey: "load_energy_today",
    label: "Home daily energy entity (optional)"
  },
  {
    formKey: "override_battery_charge_energy_today",
    overrideKey: "battery_charge_energy_today",
    label: "Battery charge today entity (optional)"
  },
  {
    formKey: "override_battery_discharge_energy_today",
    overrideKey: "battery_discharge_energy_today",
    label: "Battery discharge today entity (optional)"
  },
  {
    formKey: "override_grid_import_energy_today",
    overrideKey: "grid_import_energy_today",
    label: "Grid import today entity (optional)"
  },
  {
    formKey: "override_grid_export_energy_today",
    overrideKey: "grid_export_energy_today",
    label: "Grid export today entity (optional)"
  },
  {
    formKey: "override_pv_to_home_power",
    overrideKey: "pv_to_home_power",
    label: "PV to Home flow entity (optional)"
  },
  {
    formKey: "override_pv_to_battery_power",
    overrideKey: "pv_to_battery_power",
    label: "PV to Battery flow entity (optional)"
  },
  {
    formKey: "override_pv_to_grid_power",
    overrideKey: "pv_to_grid_power",
    label: "PV to Grid flow entity (optional)"
  },
  {
    formKey: "override_battery_to_home_power",
    overrideKey: "battery_to_home_power",
    label: "Battery to Home flow entity (optional)"
  },
  {
    formKey: "override_grid_to_home_power",
    overrideKey: "grid_to_home_power",
    label: "Grid to Home flow entity (optional)"
  },
  {
    formKey: "override_grid_to_battery_power",
    overrideKey: "grid_to_battery_power",
    label: "Grid to Battery flow entity (optional)"
  },
  {
    formKey: "override_pv_to_home_today",
    overrideKey: "pv_to_home_today",
    label: "PV to Home daily energy entity (optional)"
  },
  {
    formKey: "override_battery_to_home_today",
    overrideKey: "battery_to_home_today",
    label: "Battery to Home daily energy entity (optional)"
  },
  {
    formKey: "override_grid_to_home_today",
    overrideKey: "grid_to_home_today",
    label: "Grid to Home daily energy entity (optional)"
  }
];
class qt extends tt {
  setConfig(t) {
    this._config = this._withResolvedDevice(t);
  }
  updated(t) {
    if (super.updated(t), !this._config || this._config.device || !this.hass)
      return;
    const e = this._withResolvedDevice(this._config);
    !e?.device || e.device === this._config.device || (this._config = e, this._dispatchConfigChanged(e));
  }
  static {
    this.styles = At`
    :host {
      display: block;
    }
    ha-form {
      display: block;
    }
  `;
  }
  render() {
    if (!this.hass || !this._config) return v;
    const t = Pt(this.hass.language), e = [
      {
        name: "device",
        required: !0,
        selector: { device: { integration: "eybond_local" } }
      },
      {
        name: "name",
        selector: { text: {} }
      },
      {
        name: "show_power_flow",
        selector: { boolean: {} }
      },
      {
        name: "show_charts",
        selector: { boolean: {} }
      },
      {
        name: "show_pv",
        selector: { boolean: {} }
      },
      {
        name: "show_grid",
        selector: { boolean: {} }
      },
      {
        name: "show_battery",
        selector: { boolean: {} }
      },
      {
        name: "auto_hide_nodes",
        selector: { boolean: {} }
      },
      {
        name: "icon_scale",
        selector: {
          number: { min: 0.8, max: 1.6, step: 0.05, mode: "slider" }
        }
      },
      {
        name: "text_scale",
        selector: {
          number: { min: 0.8, max: 1.6, step: 0.05, mode: "slider" }
        }
      },
      {
        name: "weather_entity",
        selector: { entity: { domain: "weather" } }
      },
      ...Rt.map((s) => ({
        name: s.formKey,
        selector: { text: {} },
        label: t[`editor.${s.formKey}`] ?? s.label
      })),
      ...Ft.map((s) => ({
        name: s.formKey,
        selector: { entity: {} },
        label: t[`editor.${s.formKey}`] ?? s.label
      }))
    ], o = (s) => s.label ?? t[`editor.${s.name}`] ?? s.name, r = this._toFormData();
    return z`
      <ha-form
        .hass=${this.hass}
        .data=${r}
        .schema=${e}
        .computeLabel=${o}
        @value-changed=${this._valueChanged}
      ></ha-form>
    `;
  }
  _toFormData() {
    const t = this._withResolvedDevice(this._config), e = t?.entity_overrides ?? {}, o = t?.colors ?? {}, r = {
      device: t?.device ?? "",
      name: t?.name ?? "",
      show_power_flow: t?.show_power_flow ?? !0,
      show_charts: t?.show_charts ?? !0,
      show_pv: t?.show_pv ?? !0,
      show_grid: t?.show_grid ?? !0,
      show_battery: t?.show_battery ?? !0,
      auto_hide_nodes: t?.auto_hide_nodes ?? !1,
      icon_scale: t?.icon_scale ?? 1,
      text_scale: t?.text_scale ?? 1,
      weather_entity: t?.weather_entity ?? ""
    };
    for (const s of Rt)
      r[s.formKey] = o[s.colorKey] ?? "";
    for (const s of Ft)
      r[s.formKey] = e[s.overrideKey] ?? "";
    return r;
  }
  _valueChanged(t) {
    t.stopPropagation();
    const e = t.detail.value, o = {
      ...this._config?.colors ?? {}
    }, r = {
      ...this._config?.entity_overrides ?? {}
    };
    for (const i of Rt) {
      const a = e[i.formKey];
      typeof a == "string" && a.trim() ? o[i.colorKey] = a.trim() : delete o[i.colorKey];
    }
    for (const i of Ft) {
      const a = e[i.formKey];
      typeof a == "string" && a.trim() ? r[i.overrideKey] = a.trim() : delete r[i.overrideKey];
    }
    const s = {
      ...this._config,
      type: "custom:eybond-local-card",
      device: String(e.device ?? this._config?.device ?? "").trim() || Mt(this.hass),
      show_power_flow: typeof e.show_power_flow == "boolean" ? e.show_power_flow : this._config?.show_power_flow ?? !0
    };
    e.show_charts === !1 ? s.show_charts = !1 : delete s.show_charts;
    for (const i of ["show_pv", "show_grid", "show_battery"])
      e[i] === !1 ? s[i] = !1 : delete s[i];
    e.auto_hide_nodes === !0 ? s.auto_hide_nodes = !0 : delete s.auto_hide_nodes;
    for (const i of ["icon_scale", "text_scale"]) {
      const a = Number(e[i]);
      Number.isFinite(a) && Math.abs(a - 1) > 1e-3 ? s[i] = Math.min(1.6, Math.max(0.8, a)) : delete s[i];
    }
    this._assignOptionalString(s, "name", e.name), this._assignOptionalString(s, "weather_entity", e.weather_entity), Object.keys(o).length ? s.colors = o : delete s.colors, Object.keys(r).length ? s.entity_overrides = r : delete s.entity_overrides, this._dispatchConfigChanged(s);
  }
  _dispatchConfigChanged(t) {
    this.dispatchEvent(
      new CustomEvent("config-changed", {
        detail: { config: t },
        bubbles: !0,
        composed: !0
      })
    );
  }
  _withResolvedDevice(t) {
    if (!t)
      return t;
    const e = String(t.device ?? "").trim();
    if (e)
      return e === t.device ? t : { ...t, device: e };
    const o = Mt(this.hass);
    return o ? { ...t, device: o } : t;
  }
  _assignOptionalString(t, e, o) {
    if (typeof o == "string" && o.trim()) {
      t[e] = o.trim();
      return;
    }
    delete t[e];
  }
}
be([
  w({ attribute: !1 })
], qt.prototype, "hass");
be([
  Y()
], qt.prototype, "_config");
Bt("eybond-local-card-editor", qt);
var Eo = Object.defineProperty, Ot = (n, t, e, o) => {
  for (var r = void 0, s = n.length - 1, i; s >= 0; s--)
    (i = n[s]) && (r = i(t, e, r) || r);
  return r && Eo(t, e, r), r;
};
const Mo = "0.3.1";
console.info(
  `%c EYBOND-LOCAL-CARD %c ${Mo} `,
  "color: #0b1220; background: #00f6ff; font-weight: 600; padding: 2px 6px;",
  "color: #00f6ff; background: #0b1220; padding: 2px 6px;"
);
bo({
  type: "eybond-local-card",
  name: "EyeBond Local Card",
  description: "A neon-minimal power flow view for an EyeBond Local inverter.",
  preview: !0,
  documentationURL: "https://github.com/groove-max/ha-eybond-local/blob/main/docs/user/INSTALLATION.md#card"
});
class xt extends tt {
  constructor() {
    super(...arguments), this._entities = null, this._selectedNode = "home", this._registryFetched = !1;
  }
  /** Lovelace calls this to produce the visual configuration editor. */
  static getConfigElement() {
    return document.createElement("eybond-local-card-editor");
  }
  /** Lovelace calls this when the user first adds the card. Pre-fill the
   *  device field with the inverter-like EyeBond device when it can be
   *  determined unambiguously, while keeping the old single-device fallback.*/
  static getStubConfig(t) {
    return {
      type: "custom:eybond-local-card",
      device: Mt(t)
    };
  }
  setConfig(t) {
    const e = Pt(this.hass?.language), o = t?.device || Mt(this.hass);
    if (!t)
      throw new Error(e["err.invalid_config"]);
    if (!o)
      throw new Error(e["err.need_device"]);
    this._config = {
      show_power_flow: !0,
      ...t,
      device: o
    }, this._entities = null, this._registryFetched = !1;
  }
  getCardSize() {
    const t = this._config?.show_power_flow ?? !0, e = this._config?.show_charts ?? !0;
    return t && e ? 6 : t || e ? 4 : 1;
  }
  willUpdate() {
    !this.hass || !this._config?.device || (this._entities === null && (this._entities = ce(
      Ze(this.hass, this._config.device),
      this._config.entity_overrides
    )), this._registryFetched || (this._registryFetched = !0, this._fetchRegistry()));
  }
  _handleNodeClick(t) {
    this._selectedNode = t.detail.node;
  }
  async _fetchRegistry() {
    try {
      const t = await this.hass.callWS({
        type: "config/entity_registry/list"
      });
      this._entities = ce(
        Ye(t, this._config.device),
        this._config.entity_overrides
      );
    } catch (t) {
      console.warn("[eybond-local-card] entity registry fetch failed", t);
    }
  }
  static {
    this.styles = At`
    :host {
      --card-bg: linear-gradient(155deg, #0b1220 0%, #0a0f1a 60%, #080c15 100%);
      --card-border: rgba(0, 246, 255, 0.12);
    }

    ha-card {
      background: var(--card-bg);
      border: 1px solid var(--card-border);
      border-radius: 18px;
      overflow: hidden;
      padding: 18px 16px 20px;
      display: block;
      position: relative;
    }

    ha-card::before {
      content: "";
      position: absolute;
      inset: 0;
      background: radial-gradient(
        circle at 50% 0%,
        rgba(0, 246, 255, 0.08),
        transparent 60%
      );
      pointer-events: none;
    }

    .header {
      position: relative;
      padding-bottom: 8px;
      color: #fff;
    }

    .header .name {
      font-size: 15px;
      font-weight: 600;
      letter-spacing: 0.04em;
    }

    .power-flow {
      position: relative;
      padding: 6px 0 14px;
    }

    .missing {
      color: #ff7a7a;
      padding: 20px 12px;
      font-size: 13px;
    }
  `;
  }
  render() {
    if (!this.hass || !this._config) return v;
    const t = Pt(this.hass.language), e = this._entities, o = uo(this._config.colors);
    if (!e)
      return z`<ha-card><div class="missing">${t.loading}</div></ha-card>`;
    if ([
      e.pv_power,
      e.output_power,
      e.battery_percent,
      e.grid_power
    ].every((ut) => ut === null)) {
      const ut = t["err.no_sensors"].replace(
        "{device}",
        this._config.device
      );
      return z`
        <ha-card>
          <div class="missing">${ut}</div>
        </ha-card>
      `;
    }
    const s = this.hass.devices?.[this._config.device], i = this._config.name ?? s?.name_by_user ?? s?.name ?? "EyeBond Local", a = C(this.hass, e.pv_power), l = C(this.hass, e.output_power), c = C(this.hass, e.battery_power), d = C(this.hass, e.grid_power), h = this._readDirectFlows(e), y = C(this.hass, e.pv_charging_power), u = C(
      this.hass,
      e.inverter_charging_power
    ), g = Xe(this.hass, e.power_flow_summary), f = C(this.hass, e.battery_percent), b = C(this.hass, e.grid_voltage), E = C(this.hass, e.grid_frequency), x = C(
      this.hass,
      e.grid_import_energy_today
    ), k = C(
      this.hass,
      e.grid_export_energy_today
    ), M = e.grid_export_energy_today !== null, N = C(this.hass, e.pv_energy_today), B = C(this.hass, e.load_energy_today), K = C(this.hass, e.pv_to_home_today), L = C(
      this.hass,
      e.battery_to_home_today
    ), W = C(this.hass, e.grid_to_home_today), R = K !== null || L !== null || W !== null, G = C(
      this.hass,
      e.battery_charge_energy_today
    ), Z = C(
      this.hass,
      e.battery_discharge_energy_today
    ), _ = this._config.weather_entity ?? Object.keys(this.hass.states).find((ut) => ut.startsWith("weather.")) ?? null, A = _ ? this.hass.states[_] : null, H = A?.state ?? null, j = A?.attributes?.cloud_coverage ?? null, et = this.hass.states["sun.sun"], X = H === "clear-night" || et?.state === "below_horizon", { flows: P, hasDirectFlows: U, externalBattery: V } = Je({
      pv: a,
      load: l,
      battery: c,
      grid: d,
      direct: h,
      overrides: this._config.entity_overrides,
      hints: { powerFlowSummary: g, pvChargingPower: y, inverterChargingPower: u }
    }), J = U ? Math.max(
      l ?? 0,
      P.pvToHome + P.batteryToHome + P.gridToHome
    ) : l, nt = d ?? (U ? P.gridToHome + P.gridToBattery - P.pvToGrid : null), I = R ? so(
      K,
      L,
      W
    ) : U ? this._homeSharesFromFlows(P) : no(P, a, c, nt), q = R ? {
      pv: K,
      battery: L,
      grid: W
    } : null, yt = this._config.auto_hide_nodes === !0, pt = a !== null || N !== null, we = c !== null || f !== null, $e = nt !== null || b !== null || x !== null, Yt = (this._config.show_pv ?? !0) && !(yt && !pt), Zt = (this._config.show_grid ?? !0) && !(yt && !$e), Xt = (this._config.show_battery ?? !0) && !(yt && !we), _t = [];
    Yt || _t.push("pv"), Zt || _t.push("grid"), Xt || _t.push("battery");
    const xe = _t.includes(this._selectedNode) ? "home" : this._selectedNode;
    return z`
      <ha-card>
        <div class="header">
          <span class="name">${i}</span>
        </div>

        <div class="power-flow">
          <eybond-power-flow
            .i18n=${t}
            .colors=${o}
            .pvPower=${a}
            .loadPower=${J}
            .batteryPower=${c}
            .showBatteryPower=${V}
            .gridPower=${nt}
            .batterySoc=${f}
            .gridVoltage=${b}
            .gridFrequency=${E}
            .gridImportToday=${x}
            .gridExportToday=${k}
            .gridExportEnabled=${M}
            .pvTodayKwh=${N}
            .homeTodayKwh=${B}
            .batteryChargeToday=${G}
            .batteryDischargeToday=${Z}
            .flows=${P}
            .homeShares=${I}
            .homeSplitTotals=${q}
            .weatherCondition=${H}
            .cloudCoverage=${j}
            .isNight=${X}
            .showPv=${Yt}
            .showGrid=${Zt}
            .showBattery=${Xt}
            .iconScale=${this._config?.icon_scale ?? 1}
            .textScale=${this._config?.text_scale ?? 1}
            @node-click=${this._handleNodeClick}
          ></eybond-power-flow>
        </div>

        ${this._config.show_charts ?? !0 ? z`<eybond-chart-panel
              .hass=${this.hass}
              .node=${xe}
              .entities=${e}
              .i18n=${t}
              .colors=${o}
              .hiddenNodes=${_t}
              .textScale=${this._config?.text_scale ?? 1}
              @node-click=${this._handleNodeClick}
            ></eybond-chart-panel>` : v}
      </ha-card>
    `;
  }
  _readDirectFlows(t) {
    return {
      pvToHome: C(this.hass, t.pv_to_home_power),
      pvToBattery: C(this.hass, t.pv_to_battery_power),
      pvToGrid: C(this.hass, t.pv_to_grid_power),
      batteryToHome: C(this.hass, t.battery_to_home_power),
      gridToHome: C(this.hass, t.grid_to_home_power),
      gridToBattery: C(this.hass, t.grid_to_battery_power)
    };
  }
  _homeSharesFromFlows(t) {
    const e = t.pvToHome + t.batteryToHome + t.gridToHome;
    return e <= 0 ? { pv: 0, battery: 0, grid: 0, unused: 0 } : {
      pv: t.pvToHome / e,
      battery: t.batteryToHome / e,
      grid: t.gridToHome / e,
      unused: 0
    };
  }
}
Ot([
  w({ attribute: !1 })
], xt.prototype, "hass");
Ot([
  Y()
], xt.prototype, "_config");
Ot([
  Y()
], xt.prototype, "_entities");
Ot([
  Y()
], xt.prototype, "_selectedNode");
Bt("eybond-local-card", xt);
export {
  xt as EybondLocalCard
};
