/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Windows;
using System.Windows.Controls;

namespace PerformanceMonitor.Ui
{
    /// <summary>
    /// Renders a list of <see cref="MetricBarItem"/> as per-entity horizontal bar cards (label, proportional
    /// entity-colored bar, value). Shared by both apps.
    /// </summary>
    public partial class MetricBarCards : UserControl
    {
        public MetricBarCards()
        {
            InitializeComponent();
        }

        /// <summary>The bar rows to render (a list of <see cref="MetricBarItem"/>).</summary>
        public static readonly DependencyProperty ItemsProperty = DependencyProperty.Register(
            nameof(Items), typeof(IEnumerable), typeof(MetricBarCards), new PropertyMetadata(null));
        public IEnumerable? Items
        {
            get => (IEnumerable?)GetValue(ItemsProperty);
            set => SetValue(ItemsProperty, value);
        }

        private static readonly DependencyProperty WaitTextProperty = DependencyProperty.Register(
            "WaitText", typeof(string), typeof(MetricBarCards), new PropertyMetadata(null, OnWaitTextChanged));

        private string? _note;

        /// <summary>#13956: reads the bars of "Show CPU by database" while <paramref name="panel"/> is open.</summary>
        internal OpenPanelRead<IReadOnlyList<DatabaseCpu>> ReadWhileOpen(Expander panel, Action<Exception> onFailed)
        {
            var read = new OpenPanelRead<IReadOnlyList<DatabaseCpu>>((databases, text) =>
            {
                var bars = databases is null ? null : DatabaseCpu.Bars(databases);
                Items = bars;
                _note = text ?? (bars is { Count: 0 } ? DatabaseCpu.NoneText : null);
                ShowText();
            }, onFailed);
            panel.Expanded += (_, _) => _ = read.SetOpen(true);
            panel.Collapsed += (_, _) => _ = read.SetOpen(false);
            panel.IsVisibleChanged += (_, e) => _ = read.SetOnScreen((bool)e.NewValue);
            return read;
        }

        /// <summary>#13934: the bars are for the range and filters of <paramref name="grid"/>: while its rows are hidden for a newer pick, so are the bars.</summary>
        public void Follow(DataGrid grid) => EmptyState.BindWaitText(this, WaitTextProperty, grid);

        private static void OnWaitTextChanged(DependencyObject d, DependencyPropertyChangedEventArgs e) => ((MetricBarCards)d).ShowText();

        /// <summary>The grid's wait covers the panel's own sentence.</summary>
        private void ShowText()
        {
            var text = (string?)GetValue(WaitTextProperty) ?? _note;
            Bars.Visibility = text is null ? Visibility.Visible : Visibility.Collapsed;
            WaitTextBlock.Text = text ?? "";
            WaitTextBlock.Visibility = text is null ? Visibility.Collapsed : Visibility.Visible;
        }
    }
}
