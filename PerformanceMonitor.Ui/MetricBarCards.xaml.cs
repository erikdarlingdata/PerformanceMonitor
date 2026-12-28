/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections;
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

        /// <summary>#13934: the bars are drawn from the rows of <paramref name="grid"/>: while those are hidden for a newer pick, so are the bars.</summary>
        public void Follow(DataGrid grid) => EmptyState.BindWaitText(this, WaitTextProperty, grid);

        private static void OnWaitTextChanged(DependencyObject d, DependencyPropertyChangedEventArgs e)
        {
            var cards = (MetricBarCards)d;
            var text = (string?)e.NewValue;
            cards.Bars.Visibility = text is null ? Visibility.Visible : Visibility.Collapsed;
            cards.WaitTextBlock.Text = text ?? "";
            cards.WaitTextBlock.Visibility = text is null ? Visibility.Collapsed : Visibility.Visible;
        }
    }
}
