//+------------------------------------------------------------------+
//|                                      Exness_USC_MultiEngine.mq5  |
//|  Ultra-Low-Risk 5-Engine Multi-Asset Risk-Free Pyramid EA (USC)  |
//|  Engines: E1_M1_RSI5, E3_M15_ST, E4_M15_EMA20, E6_H1_Donch,      |
//|           M6_H1_Pullback (All 5 passed 2020-2026 + 2025-26 Blind)|
//+------------------------------------------------------------------+
#property strict
#property version   "1.00"

#include <Trade\Trade.mqh>

input double InpBaseLot        = 0.01;   // Minimum USC lot (ultra-low risk)
input int    InpMaxPyrAdds     = 3;      // Max risk-free house-money pyramid adds
input double InpDailyLossPct   = 2.0;    // Daily equity loss cap (%)
input double InpMaxSpreadFrac  = 0.12;   // Skip entry if spread > 12% of SL distance
input int    InpMaxCampaigns   = 12;     // Max simultaneous (symbol, engine) campaigns
input int    InpMagicBase      = 880000; // Base magic number
input string InpSymbolsCSV     = "XAUUSDc,BTCUSDc,USDJPYc,EURUSDc,GBPUSDc,XAGUSDc,ETHUSDc";

CTrade trade;

string   g_syms[];
int      g_symCount = 0;
datetime g_lastBarM1[];
datetime g_lastBarM15[];
datetime g_lastBarH1[];
int      g_dayKey = -1;
double   g_dayStartEquity = 0.0;
datetime g_lastHeartbeat = 0;

//--- Helper: normalize volume to symbol step/min/max
double NormLot(const string sym, double lot)
{
   double vmin = SymbolInfoDouble(sym, SYMBOL_VOLUME_MIN);
   double vmax = SymbolInfoDouble(sym, SYMBOL_VOLUME_MAX);
   double vstp = SymbolInfoDouble(sym, SYMBOL_VOLUME_STEP);
   if(vstp <= 0.0) vstp = 0.01;
   double v = MathFloor(lot / vstp + 1e-9) * vstp;
   if(v < vmin) v = vmin;
   if(v > vmax) v = vmax;
   return NormalizeDouble(v, 2);
}

//--- Helper: check if symbol is crypto (trades 24/7)
bool IsCrypto(const string sym)
{
   return (StringFind(sym, "BTC") >= 0 || StringFind(sym, "ETH") >= 0);
}

//--- Helper: compute SMA directly from Close array (newest index 0 -> oldest)
double CalcSMA(const double &c[], int shift, int period)
{
   if(ArraySize(c) < shift + period) return 0.0;
   double s = 0.0;
   for(int i = shift; i < shift + period; i++) s += c[i];
   return s / period;
}

//--- Helper: compute EMA from series-ordered Close array (index 0 = newest)
double CalcEMA(const double &c[], int shift, int period)
{
   int n = ArraySize(c);
   int start = MathMin(n - 1, shift + period * 4);
   if(start <= shift) return c[shift];
   double k = 2.0 / (period + 1.0);
   double ema = c[start];
   for(int i = start - 1; i >= shift; i--)
      ema = c[i] * k + ema * (1.0 - k);
   return ema;
}

//--- Helper: compute Wilder ATR(period) at shift on series arrays
double CalcATR(const double &h[], const double &l[], const double &c[], int shift, int period)
{
   int n = ArraySize(c);
   if(n < shift + period + 2) return 0.0;
   double sum = 0.0;
   for(int i = shift; i < shift + period; i++)
   {
      double tr1 = h[i] - l[i];
      double tr2 = MathAbs(h[i] - c[i + 1]);
      double tr3 = MathAbs(l[i] - c[i + 1]);
      sum += MathMax(tr1, MathMax(tr2, tr3));
   }
   return sum / period;
}

//--- Helper: compute Wilder RSI(period) at shift on series-ordered Close array
double CalcRSI(const double &c[], int shift, int period)
{
   int n = ArraySize(c);
   int start = MathMin(n - 2, shift + period * 6);
   if(start <= shift + period) return 50.0;
   double avgG = 0.0, avgL = 0.0;
   for(int i = start; i > start - period; i--)
   {
      double d = c[i - 1] - c[i];
      if(d > 0) avgG += d; else avgL -= d;
   }
   avgG /= period;
   avgL /= period;
   for(int i = start - period; i > shift; i--)
   {
      double d = c[i - 1] - c[i];
      double g = (d > 0) ? d : 0.0;
      double lo = (d < 0) ? -d : 0.0;
      avgG = (avgG * (period - 1) + g) / period;
      avgL = (avgL * (period - 1) + lo) / period;
   }
   if(avgL <= 1e-12) return 100.0;
   double rs = avgG / avgL;
   return 100.0 - (100.0 / (1.0 + rs));
}

//--- Helper: compute Supertrend(10, 3.0) direction at shift 1 and shift 2
bool CalcSupertrendDirs(const double &h[], const double &l[], const double &c[], int &dir1, int &dir2)
{
   int n = ArraySize(c);
   if(n < 120) return false;
   int start = 100;
   double prevUpper = 0.0, prevLower = 0.0;
   int prevDir = 1;
   dir1 = 0; dir2 = 0;
   for(int i = start; i >= 1; i--)
   {
      double atr = CalcATR(h, l, c, i, 10);
      if(atr <= 0.0) continue;
      double hl2 = 0.5 * (h[i] + l[i]);
      double basicU = hl2 + 3.0 * atr;
      double basicL = hl2 - 3.0 * atr;
      double finalU = (prevUpper == 0.0 || basicU < prevUpper || c[i + 1] > prevUpper) ? basicU : prevUpper;
      double finalL = (prevLower == 0.0 || basicL > prevLower || c[i + 1] < prevLower) ? basicL : prevLower;
      int curDir = prevDir;
      if(prevDir == -1 && c[i] > finalU) curDir = 1;
      else if(prevDir == 1 && c[i] < finalL) curDir = -1;
      if(i == 2) dir2 = curDir;
      if(i == 1) dir1 = curDir;
      prevUpper = finalU;
      prevLower = finalL;
      prevDir = curDir;
   }
   return (dir1 != 0 && dir2 != 0);
}

//--- Helper: count active positions for a specific magic number
int CountMagicPositions(const string sym, long magic)
{
   int cnt = 0;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      if(PositionGetTicket(i) == 0) continue;
      if(PositionGetString(POSITION_SYMBOL) == sym && PositionGetInteger(POSITION_MAGIC) == magic)
         cnt++;
   }
   return cnt;
}

//--- Helper: count total unique active campaigns across our magic range
int CountTotalCampaigns()
{
   long magics[];
   int mcnt = 0;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      if(PositionGetTicket(i) == 0) continue;
      long m = PositionGetInteger(POSITION_MAGIC);
      if(m < InpMagicBase || m >= InpMagicBase + 10000) continue;
      bool seen = false;
      for(int k = 0; k < mcnt; k++) if(magics[k] == m) { seen = true; break; }
      if(!seen)
      {
         ArrayResize(magics, mcnt + 1);
         magics[mcnt++] = m;
      }
   }
   return mcnt;
}

//--- Helper: check daily equity loss cap
bool DailyLossCapHit()
{
   MqlDateTime dt;
   TimeGMT(dt);
   int key = dt.year * 1000 + dt.day_of_year;
   double eq = AccountInfoDouble(ACCOUNT_EQUITY);
   if(key != g_dayKey || g_dayStartEquity <= 0.0)
   {
      g_dayKey = key;
      g_dayStartEquity = eq;
      return false;
   }
   double ddPct = (g_dayStartEquity - eq) / g_dayStartEquity * 100.0;
   return (ddPct >= InpDailyLossPct);
}

//--- Helper: open campaign entry with spread guard
void TryOpenEntry(const string sym, long magic, bool isBuy, double slDist, double trailDist, const string tag)
{
   if(DailyLossCapHit()) return;
   if(CountMagicPositions(sym, magic) > 0) return;
   if(CountTotalCampaigns() >= InpMaxCampaigns) return;
   if(slDist <= 0.0) return;

   double bid = SymbolInfoDouble(sym, SYMBOL_BID);
   double ask = SymbolInfoDouble(sym, SYMBOL_ASK);
   if(bid <= 0.0 || ask <= 0.0) return;
   double spread = ask - bid;
   if(spread > slDist * InpMaxSpreadFrac) return;

   int digits = (int)SymbolInfoInteger(sym, SYMBOL_DIGITS);
   double pt = SymbolInfoDouble(sym, SYMBOL_POINT);
   double minStop = (double)SymbolInfoInteger(sym, SYMBOL_TRADE_STOPS_LEVEL) * pt;
   double effSL = MathMax(slDist, minStop + spread * 2.0);

   double entry = isBuy ? ask : bid;
   double sl = isBuy ? NormalizeDouble(entry - effSL, digits) : NormalizeDouble(entry + effSL, digits);
   double lot = NormLot(sym, InpBaseLot);

   // Encode initial R (slDist) & trailDist cleanly inside comment: "E1|R=12.34|T=20.00"
   string cmt = StringFormat("%s|R=%.5f|T=%.5f", tag, effSL, trailDist);

   trade.SetExpertMagicNumber(magic);
   trade.SetDeviationInPoints(30);
   bool ok = isBuy ? trade.Buy(lot, sym, 0.0, sl, 0.0, cmt) : trade.Sell(lot, sym, 0.0, sl, 0.0, cmt);
   if(ok)
      PrintFormat("[USC-EA] OPEN %s %s %s lot=%.2f entry=%.5f sl=%.5f (spr=%.1f%% of R)",
                  tag, sym, isBuy ? "BUY" : "SELL", lot, entry, sl, (spread / effSL) * 100.0);
   else
      PrintFormat("[USC-EA] OPEN_ERR %s %s ret=%d", tag, sym, trade.ResultRetcode());
}

//--- Helper: parse R and T from position comment
bool ParseRT(const string cmt, double &rVal, double &tVal)
{
   int pr = StringFind(cmt, "|R=");
   int pt = StringFind(cmt, "|T=");
   if(pr < 0 || pt < 0 || pt <= pr) return false;
   rVal = StringToDouble(StringSubstr(cmt, pr + 3, pt - (pr + 3)));
   tVal = StringToDouble(StringSubstr(cmt, pt + 3));
   return (rVal > 0.0 && tVal > 0.0);
}

//--- Manage all active campaigns: 4-step risk-free pyramid + peak trailing stop
void ManageOpenCampaigns()
{
   // Gather unique (sym, magic) campaigns
   long   mList[];
   string sList[];
   int    cCount = 0;

   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      if(PositionGetTicket(i) == 0) continue;
      long m = PositionGetInteger(POSITION_MAGIC);
      if(m < InpMagicBase || m >= InpMagicBase + 10000) continue;
      string sym = PositionGetString(POSITION_SYMBOL);
      bool seen = false;
      for(int k = 0; k < cCount; k++)
         if(mList[k] == m && sList[k] == sym) { seen = true; break; }
      if(!seen)
      {
         ArrayResize(mList, cCount + 1);
         ArrayResize(sList, cCount + 1);
         mList[cCount] = m;
         sList[cCount] = sym;
         cCount++;
      }
   }

   for(int c = 0; c < cCount; c++)
   {
      string sym = sList[c];
      long magic = mList[c];
      int digits = (int)SymbolInfoInteger(sym, SYMBOL_DIGITS);
      double pt = SymbolInfoDouble(sym, SYMBOL_POINT);
      double bid = SymbolInfoDouble(sym, SYMBOL_BID);
      double ask = SymbolInfoDouble(sym, SYMBOL_ASK);
      if(bid <= 0.0 || ask <= 0.0) continue;

      // Find earliest (base) position in campaign to read baseEntry, dir, R, T, count
      ulong  baseTicket = 0;
      datetime earliestTime = LONG_MAX;
      double baseEntry = 0.0, rDist = 0.0, tDist = 0.0;
      bool   isBuy = true;
      int    posCount = 0;
      string baseTag = "EA";

      for(int i = PositionsTotal() - 1; i >= 0; i--)
      {
         ulong tk = PositionGetTicket(i);
         if(tk == 0) continue;
         if(PositionGetString(POSITION_SYMBOL) != sym || PositionGetInteger(POSITION_MAGIC) != magic) continue;
         posCount++;
         datetime ot = (datetime)PositionGetInteger(POSITION_TIME);
         if(ot < earliestTime)
         {
            earliestTime = ot;
            baseTicket = tk;
            baseEntry = PositionGetDouble(POSITION_PRICE_OPEN);
            isBuy = (PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY);
            string cmt = PositionGetString(POSITION_COMMENT);
            int pSep = StringFind(cmt, "|");
            if(pSep > 0) baseTag = StringSubstr(cmt, 0, pSep);
            ParseRT(cmt, rDist, tDist);
         }
      }
      if(baseTicket == 0 || rDist <= 0.0) continue;

      double curPx = isBuy ? bid : ask;
      double gainR = isBuy ? (curPx - baseEntry) / rDist : (baseEntry - curPx) / rDist;

      // Target SL lock & pyramid ladder (strictly house-money: SL moves into profit BEFORE/WITH add!)
      double targetSL = 0.0;
      int desiredPos = 1;

      if(gainR >= 2.40)      { targetSL = isBuy ? baseEntry + 1.65 * rDist : baseEntry - 1.65 * rDist; desiredPos = MathMin(1 + InpMaxPyrAdds, 4); }
      else if(gainR >= 1.60) { targetSL = isBuy ? baseEntry + 0.95 * rDist : baseEntry - 0.95 * rDist; desiredPos = MathMin(1 + InpMaxPyrAdds, 3); }
      else if(gainR >= 0.85) { targetSL = isBuy ? baseEntry + 0.35 * rDist : baseEntry - 0.35 * rDist; desiredPos = MathMin(1 + InpMaxPyrAdds, 2); }

      // After +0.85R, also compute wide peak-trailing stop
      if(gainR >= 0.85 && tDist > 0.0)
      {
         double trailSL = isBuy ? (curPx - tDist) : (curPx + tDist);
         if(isBuy) targetSL = MathMax(targetSL, trailSL);
         else      targetSL = (targetSL == 0.0) ? trailSL : MathMin(targetSL, trailSL);
      }

      if(targetSL > 0.0)
      {
         double minStop = (double)SymbolInfoInteger(sym, SYMBOL_TRADE_STOPS_LEVEL) * pt;
         if(isBuy)  targetSL = MathMin(targetSL, bid - minStop - pt * 5);
         else       targetSL = MathMax(targetSL, ask + minStop + pt * 5);
         targetSL = NormalizeDouble(targetSL, digits);

         // Tighten SL on all positions in campaign (never widen SL)
         for(int i = PositionsTotal() - 1; i >= 0; i--)
         {
            ulong tk = PositionGetTicket(i);
            if(tk == 0) continue;
            if(PositionGetString(POSITION_SYMBOL) != sym || PositionGetInteger(POSITION_MAGIC) != magic) continue;
            double curSL = PositionGetDouble(POSITION_SL);
            bool improve = isBuy ? (curSL == 0.0 || targetSL > curSL + pt * 3)
                                 : (curSL == 0.0 || targetSL < curSL - pt * 3);
            if(improve)
            {
               trade.SetExpertMagicNumber(magic);
               trade.PositionModify(tk, targetSL, 0.0);
            }
         }

         // Risk-free pyramid add (only if combined SL is already well in profit & spread is clean)
         if(posCount < desiredPos && !DailyLossCapHit())
         {
            double spread = ask - bid;
            if(spread <= rDist * InpMaxSpreadFrac)
            {
               double lot = NormLot(sym, InpBaseLot);
               string cmt = StringFormat("%s_P%d|R=%.5f|T=%.5f", baseTag, posCount, rDist, tDist);
               trade.SetExpertMagicNumber(magic);
               trade.SetDeviationInPoints(30);
               bool ok = isBuy ? trade.Buy(lot, sym, 0.0, targetSL, 0.0, cmt)
                               : trade.Sell(lot, sym, 0.0, targetSL, 0.0, cmt);
               if(ok)
                  PrintFormat("[USC-EA] PYRAMID#%d %s %s %s lot=%.2f gain=%.2fR lockSL=%.5f",
                              posCount, baseTag, sym, isBuy ? "BUY" : "SELL", lot, gainR, targetSL);
            }
         }
      }
   }
}

//--- Scan M1 Engine (E1_1m_RSI5)
void ScanM1(int idx)
{
   string sym = g_syms[idx];
   datetime bt = iTime(sym, PERIOD_M1, 0);
   if(bt == 0 || bt == g_lastBarM1[idx]) return;
   g_lastBarM1[idx] = bt;

   // London + NY session filter (07:00-20:59 UTC), 24/7 for crypto
   MqlDateTime dt;
   TimeGMT(dt);
   if(!IsCrypto(sym) && (dt.hour < 7 || dt.hour > 20)) return;

   double o[], h[], l[], c[];
   ArraySetAsSeries(o, true); ArraySetAsSeries(h, true);
   ArraySetAsSeries(l, true); ArraySetAsSeries(c, true);
   if(CopyOpen(sym, PERIOD_M1, 0, 1460, o) < 1450) return;
   if(CopyHigh(sym, PERIOD_M1, 0, 1460, h) < 1450) return;
   if(CopyLow(sym, PERIOD_M1, 0, 1460, l) < 1450) return;
   if(CopyClose(sym, PERIOD_M1, 0, 1460, c) < 1450) return;

   double sma1440 = CalcSMA(c, 1, 1440);
   double sma240  = CalcSMA(c, 1, 240);
   double rsiPrev = CalcRSI(c, 2, 5);
   double atr14   = CalcATR(h, l, c, 1, 14);
   if(atr14 <= 0.0 || sma1440 <= 0.0) return;

   double rng = h[1] - l[1];
   if(rng <= 0.0) return;
   double closePos = (c[1] - l[1]) / rng;
   long magic = InpMagicBase + idx * 100 + 1;

   // Long: Macro up + RSI(5)[2] <= 25 + green reclaim breaking High[2] closing top 40%
   if(c[1] > sma1440 && sma240 > sma1440 && rsiPrev <= 25.0 &&
      c[1] > o[1] && c[1] > h[2] && closePos >= 0.60)
   {
      TryOpenEntry(sym, magic, true, 16.0 * atr14, 26.0 * atr14, "E1");
   }
   // Short: Macro down + RSI(5)[2] >= 75 + red reclaim breaking Low[2] closing bottom 40%
   else if(c[1] < sma1440 && sma240 < sma1440 && rsiPrev >= 75.0 &&
           c[1] < o[1] && c[1] < l[2] && closePos <= 0.40)
   {
      TryOpenEntry(sym, magic, false, 16.0 * atr14, 26.0 * atr14, "E1");
   }
}

//--- Scan M15 Engines (E3_15m_ST + E4_15m_EMA20)
void ScanM15(int idx)
{
   string sym = g_syms[idx];
   datetime bt = iTime(sym, PERIOD_M15, 0);
   if(bt == 0 || bt == g_lastBarM15[idx]) return;
   g_lastBarM15[idx] = bt;

   double o[], h[], l[], c[];
   ArraySetAsSeries(o, true); ArraySetAsSeries(h, true);
   ArraySetAsSeries(l, true); ArraySetAsSeries(c, true);
   if(CopyOpen(sym, PERIOD_M15, 0, 260, o) < 250) return;
   if(CopyHigh(sym, PERIOD_M15, 0, 260, h) < 250) return;
   if(CopyLow(sym, PERIOD_M15, 0, 260, l) < 250) return;
   if(CopyClose(sym, PERIOD_M15, 0, 260, c) < 250) return;

   double ema200 = CalcEMA(c, 1, 200);
   double ema20  = CalcEMA(c, 1, 20);
   double atr14  = CalcATR(h, l, c, 1, 14);
   if(atr14 <= 0.0 || ema200 <= 0.0) return;

   // E3: Supertrend(10,3) flip in EMA200 direction
   int d1 = 0, d2 = 0;
   if(CalcSupertrendDirs(h, l, c, d1, d2))
   {
      long m3 = InpMagicBase + idx * 100 + 3;
      if(d2 == -1 && d1 == 1 && c[1] > ema200)
         TryOpenEntry(sym, m3, true, 3.5 * atr14, 5.0 * atr14, "E3");
      else if(d2 == 1 && d1 == -1 && c[1] < ema200)
         TryOpenEntry(sym, m3, false, 3.5 * atr14, 5.0 * atr14, "E3");
   }

   // E4: Macro EMA20 pullback touch & reclaim
   long m4 = InpMagicBase + idx * 100 + 4;
   if(c[1] > ema200 && ema20 > ema200 && l[1] <= ema20 && c[1] > ema20 && c[1] > o[1])
      TryOpenEntry(sym, m4, true, 3.5 * atr14, 5.0 * atr14, "E4");
   else if(c[1] < ema200 && ema20 < ema200 && h[1] >= ema20 && c[1] < ema20 && c[1] < o[1])
      TryOpenEntry(sym, m4, false, 3.5 * atr14, 5.0 * atr14, "E4");
}

//--- Scan H1 Engines (E6_1h_Donch + M6_1h_Pullback)
void ScanH1(int idx)
{
   string sym = g_syms[idx];
   datetime bt = iTime(sym, PERIOD_H1, 0);
   if(bt == 0 || bt == g_lastBarH1[idx]) return;
   g_lastBarH1[idx] = bt;

   double o[], h[], l[], c[];
   ArraySetAsSeries(o, true); ArraySetAsSeries(h, true);
   ArraySetAsSeries(l, true); ArraySetAsSeries(c, true);
   if(CopyOpen(sym, PERIOD_H1, 0, 260, o) < 250) return;
   if(CopyHigh(sym, PERIOD_H1, 0, 260, h) < 250) return;
   if(CopyLow(sym, PERIOD_H1, 0, 260, l) < 250) return;
   if(CopyClose(sym, PERIOD_H1, 0, 260, c) < 250) return;

   double ema200 = CalcEMA(c, 1, 200);
   double ema20  = CalcEMA(c, 1, 20);
   double atr14  = CalcATR(h, l, c, 1, 14);
   if(atr14 <= 0.0 || ema200 <= 0.0) return;

   // E6: 24-bar Donchian breakout in EMA200 direction
   double hh = h[2], ll = l[2];
   for(int i = 3; i < 26; i++) { if(h[i] > hh) hh = h[i]; if(l[i] < ll) ll = l[i]; }
   long m6 = InpMagicBase + idx * 100 + 6;
   if(c[1] > hh && c[1] > ema200)
      TryOpenEntry(sym, m6, true, 3.0 * atr14, 4.0 * atr14, "E6");
   else if(c[1] < ll && c[1] < ema200)
      TryOpenEntry(sym, m6, false, 3.0 * atr14, 4.0 * atr14, "E6");

   // M6: H1 EMA20 pullback reclaim
   long m7 = InpMagicBase + idx * 100 + 7;
   if(c[1] > ema200 && ema20 > ema200 && l[1] <= ema20 && c[1] > ema20 && c[1] > o[1])
      TryOpenEntry(sym, m7, true, 3.0 * atr14, 4.0 * atr14, "M6");
   else if(c[1] < ema200 && ema20 < ema200 && h[1] >= ema20 && c[1] < ema20 && c[1] < o[1])
      TryOpenEntry(sym, m7, false, 3.0 * atr14, 4.0 * atr14, "M6");
}

//--- Escape JSON string safely
string JsonEsc(string s)
{
   StringReplace(s, "\\", "\\\\");
   StringReplace(s, "\"", "\\\"");
   return s;
}

//--- Write live 3-second JSON telemetry (balance, equity, floating PnL, open positions, recent deals)
void WriteHeartbeat()
{
   if(TimeCurrent() - g_lastHeartbeat < 3) return;
   g_lastHeartbeat = TimeCurrent();

   string symStr = "";
   for(int i = 0; i < g_symCount; i++)
      symStr += (i > 0 ? "," : "") + g_syms[i];

   // Open positions array + floating PnL
   string posJson = "[";
   double floatPnl = 0.0;
   int pAdded = 0;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong tk = PositionGetTicket(i);
      if(tk == 0) continue;
      string psym = PositionGetString(POSITION_SYMBOL);
      bool isBuy = (PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY);
      double vol = PositionGetDouble(POSITION_VOLUME);
      double op  = PositionGetDouble(POSITION_PRICE_OPEN);
      double cp  = PositionGetDouble(POSITION_PRICE_CURRENT);
      double sl  = PositionGetDouble(POSITION_SL);
      double pnl = PositionGetDouble(POSITION_PROFIT) + PositionGetDouble(POSITION_SWAP);
      long   ot  = PositionGetInteger(POSITION_TIME);
      string cmt = JsonEsc(PositionGetString(POSITION_COMMENT));
      floatPnl += pnl;
      if(pAdded > 0) posJson += ",";
      posJson += StringFormat(
         "{\"ticket\":%I64u,\"sym\":\"%s\",\"side\":\"%s\",\"lot\":%.2f,\"open\":%.5f,\"cur\":%.5f,\"sl\":%.5f,\"pnl\":%.2f,\"ot\":%I64d,\"cmt\":\"%s\"}",
         tk, psym, isBuy ? "BUY" : "SELL", vol, op, cp, sl, pnl, ot, cmt
      );
      pAdded++;
   }
   posJson += "]";

   // Today's closed PnL + last 20 closed deals
   MqlDateTime dtNow;
   TimeGMT(dtNow);
   dtNow.hour = 0; dtNow.min = 0; dtNow.sec = 0;
   datetime dayStart = StructToTime(dtNow);
   datetime fromHist = TimeCurrent() - 7 * 86400;
   double todayPnl = 0.0;
   int todayTrades = 0, todayWins = 0;
   string dealsJson = "[";
   int dAdded = 0;
   if(HistorySelect(fromHist, TimeCurrent() + 3600))
   {
      int totalD = HistoryDealsTotal();
      for(int i = totalD - 1; i >= 0; i--)
      {
         ulong dtk = HistoryDealGetTicket(i);
         if(dtk == 0) continue;
         long entryType = HistoryDealGetInteger(dtk, DEAL_ENTRY);
         if(entryType != DEAL_ENTRY_OUT && entryType != DEAL_ENTRY_INOUT) continue;
         double dpnl = HistoryDealGetDouble(dtk, DEAL_PROFIT) + HistoryDealGetDouble(dtk, DEAL_SWAP) + HistoryDealGetDouble(dtk, DEAL_COMMISSION);
         datetime dtime = (datetime)HistoryDealGetInteger(dtk, DEAL_TIME);
         if(dtime >= dayStart)
         {
            todayPnl += dpnl;
            todayTrades++;
            if(dpnl > 0.0) todayWins++;
         }
         if(dAdded < 20)
         {
            string dsym = HistoryDealGetString(dtk, DEAL_SYMBOL);
            long dtype  = HistoryDealGetInteger(dtk, DEAL_TYPE);
            double dlot = HistoryDealGetDouble(dtk, DEAL_VOLUME);
            double dpx  = HistoryDealGetDouble(dtk, DEAL_PRICE);
            string dcmt = JsonEsc(HistoryDealGetString(dtk, DEAL_COMMENT));
            if(dAdded > 0) dealsJson += ",";
            dealsJson += StringFormat(
               "{\"t\":%I64d,\"sym\":\"%s\",\"side\":\"%s\",\"lot\":%.2f,\"px\":%.5f,\"pnl\":%.2f,\"cmt\":\"%s\"}",
               (long)dtime, dsym, (dtype == DEAL_TYPE_SELL ? "BUY" : "SELL"), dlot, dpx, dpnl, dcmt
            );
            dAdded++;
         }
      }
   }
   dealsJson += "]";

   int h = FileOpen("usc_bot_status.tmp", FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(h != INVALID_HANDLE)
   {
      string json = StringFormat(
         "{\"ts\":%I64d,\"login\":%I64d,\"server\":\"%s\",\"currency\":\"%s\",\"balance\":%.2f,\"equity\":%.2f,\"floating_pnl\":%.2f,\"today_pnl\":%.2f,\"today_trades\":%d,\"today_wins\":%d,\"margin\":%.2f,\"free_margin\":%.2f,\"open_positions\":%d,\"campaigns\":%d,\"daily_cap_hit\":%s,\"symbols\":\"%s\",\"positions\":%s,\"closed\":%s}\n",
         (long)TimeGMT(),
         AccountInfoInteger(ACCOUNT_LOGIN),
         AccountInfoString(ACCOUNT_SERVER),
         AccountInfoString(ACCOUNT_CURRENCY),
         AccountInfoDouble(ACCOUNT_BALANCE),
         AccountInfoDouble(ACCOUNT_EQUITY),
         floatPnl,
         todayPnl,
         todayTrades,
         todayWins,
         AccountInfoDouble(ACCOUNT_MARGIN),
         AccountInfoDouble(ACCOUNT_MARGIN_FREE),
         PositionsTotal(),
         CountTotalCampaigns(),
         DailyLossCapHit() ? "true" : "false",
         symStr,
         posJson,
         dealsJson
      );
      FileWriteString(h, json);
      FileClose(h);
      FileMove("usc_bot_status.tmp", 0, "usc_bot_status.json", FILE_REWRITE);
   }
}

int OnInit()
{
   string parts[];
   int n = StringSplit(InpSymbolsCSV, ',', parts);
   g_symCount = 0;
   for(int i = 0; i < n; i++)
   {
      string s = parts[i];
      StringTrimLeft(s); StringTrimRight(s);
      if(StringLen(s) == 0) continue;
      if(SymbolSelect(s, true) && SymbolInfoInteger(s, SYMBOL_TRADE_MODE) == SYMBOL_TRADE_MODE_FULL)
      {
         ArrayResize(g_syms, g_symCount + 1);
         g_syms[g_symCount++] = s;
      }
   }
   ArrayResize(g_lastBarM1, g_symCount);  ArrayInitialize(g_lastBarM1, 0);
   ArrayResize(g_lastBarM15, g_symCount); ArrayInitialize(g_lastBarM15, 0);
   ArrayResize(g_lastBarH1, g_symCount);  ArrayInitialize(g_lastBarH1, 0);

   g_dayStartEquity = AccountInfoDouble(ACCOUNT_EQUITY);
   EventSetTimer(3);
   PrintFormat("[USC-EA] Started on login=%I64d server=%s currency=%s balance=%.2f active_syms=%d base_lot=%.2f",
               AccountInfoInteger(ACCOUNT_LOGIN), AccountInfoString(ACCOUNT_SERVER),
               AccountInfoString(ACCOUNT_CURRENCY), AccountInfoDouble(ACCOUNT_BALANCE),
               g_symCount, InpBaseLot);
   WriteHeartbeat();
   return(INIT_SUCCEEDED);
}

void OnDeinit(const int reason)
{
   EventKillTimer();
}

void OnTimer()
{
   if(!TerminalInfoInteger(TERMINAL_CONNECTED) || !TerminalInfoInteger(TERMINAL_TRADE_ALLOWED))
      return;
   ManageOpenCampaigns();
   for(int i = 0; i < g_symCount; i++)
   {
      ScanM1(i);
      ScanM15(i);
      ScanH1(i);
   }
   WriteHeartbeat();
}
