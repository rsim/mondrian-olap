# frozen_string_literal: true

require_relative "test_helper"
require 'minitest/mock'

describe "Query" do
  def qt(name)
    ActiveRecord::Base.connection.quote_table_name(name.to_s)
  end

  before(:all) do
    @olap = Mondrian::OLAP::Connection.create(CONNECTION_PARAMS_WITH_CATALOG)
    @sql = ActiveRecord::Base.connection

    @query_string = <<~MDX
      SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
              {[Product].children} ON ROWS
        FROM  [Sales]
        WHERE ([Time].[2010].[Q1], [Customers].[USA].[CA])
    MDX

    @sql_select = <<~SQL
      SELECT SUM(unit_sales) unit_sales_sum, SUM(store_sales) store_sales_sum
      FROM sales
        LEFT JOIN products ON sales.product_id = products.id
        LEFT JOIN product_classes ON products.product_class_id = product_classes.id
        LEFT JOIN #{qt :time} ON sales.time_id = #{qt :time}.id
        LEFT JOIN customers ON sales.customer_id = customers.id
      WHERE #{qt :time}.the_year = 2010 AND #{qt :time}.quarter = 'Q1'
        AND customers.country = 'USA' AND customers.state_province = 'CA'
      GROUP BY product_classes.product_family
      ORDER BY product_classes.product_family
    SQL
  end

  def sql_select_numbers(select_string)
    @sql.select_rows(select_string).map do |rows|
      rows.map { |col| BigDecimal(col.to_s) }
    end
  end

  describe "result" do
    before(:all) do

      # TODO: replace hardcoded expected values with result of SQL query
      @expected_column_names = ["Unit Sales", "Store Sales"]
      @expected_column_full_names = ["[Measures].[Unit Sales]", "[Measures].[Store Sales]"]
      @expected_drillable_columns = [false, false]
      @expected_row_names = ["Drink", "Food", "Non-Consumable"]
      @expected_row_full_names = ["[Product].[Drink]", "[Product].[Food]", "[Product].[Non-Consumable]"]
      @expected_drillable_rows = [true, true, true]

      # AR JDBC driver always returns strings, need to convert to BigDecimal
      @expected_result_values = sql_select_numbers(@sql_select)

      @expected_result_values_by_columns =
        [@expected_result_values.map { |row| row[0] }, @expected_result_values.map { |row| row[1] }]

      @result = @olap.execute @query_string
    end

    it "should return axes" do
      assert_equal 2, @result.axes_count
    end

    it "should return column names" do
      assert_equal @expected_column_names, @result.column_names
      assert_equal @expected_column_full_names, @result.column_full_names
    end

    it "should return row names" do
      assert_equal @expected_row_names, @result.row_names
      assert_equal @expected_row_full_names, @result.row_full_names
    end

    it "should return axis by index names" do
      assert_equal @expected_column_names, @result.axis_names[0]
      assert_equal @expected_column_full_names, @result.axis_full_names[0]
    end

    it "should return column members" do
      assert_equal @expected_column_names, @result.column_members.map(&:name)
      assert_equal @expected_column_full_names, @result.column_members.map(&:full_name)
      assert_equal @expected_drillable_columns, @result.column_members.map(&:drillable?)
    end

    it "should return row members" do
      assert_equal @expected_row_names, @result.row_members.map(&:name)
      assert_equal @expected_row_full_names, @result.row_members.map(&:full_name)
      assert_equal @expected_drillable_rows, @result.row_members.map(&:drillable?)
    end

    it "should return cells" do
      assert_equal @expected_result_values, @result.values
    end

    it "should return cells with specified axes number sequence" do
      assert_equal @expected_result_values_by_columns, @result.values(0, 1)
    end

    it "should return cells with specified axes name sequence" do
      assert_equal @expected_result_values_by_columns, @result.values(:columns, :rows)
    end

    it "should return cells for one axis query" do
      result = @olap.execute <<~MDX
        SELECT {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS
          FROM [Sales]
          WHERE ([Time].[2010].[Q1], [Customers].[USA].[CA])
      MDX
      expected_values = @expected_result_values.transpose.map(&:sum)
      assert_equal expected_values, result.values
      assert_equal expected_values, result.values(:columns)
      assert_equal expected_values, result.values(0)
    end

    it "should return formatted cells" do
      assert_equal @expected_result_values, @result.formatted_values.map { |r| r.map { |s| BigDecimal(s.gsub(',', '')) } }
    end

  end

  describe "builder" do

    before do
      @query = @olap.from('Sales')
    end

    describe "from cube" do
      it "should return query" do
        assert_kind_of Mondrian::OLAP::Query, @query
        assert_equal 'Sales', @query.cube_name
      end
    end

    describe "columns" do
      it "should accept list" do
        assert_same @query, @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]')
        assert_equal ['[Measures].[Unit Sales]', '[Measures].[Store Sales]'], @query.columns
      end

      it "should accept list as array" do
        @query.columns(['[Measures].[Unit Sales]', '[Measures].[Store Sales]'])
        assert_equal ['[Measures].[Unit Sales]', '[Measures].[Store Sales]'], @query.columns
      end

      it "should accept with several method calls" do
        @query.columns('[Measures].[Unit Sales]').columns('[Measures].[Store Sales]')
        assert_equal ['[Measures].[Unit Sales]', '[Measures].[Store Sales]'], @query.columns
      end
    end

    describe "other axis" do
      it "should accept axis with index member list" do
        @query.axis(0, '[Measures].[Unit Sales]', '[Measures].[Store Sales]')
        assert_equal ['[Measures].[Unit Sales]', '[Measures].[Store Sales]'], @query.axis(0)
      end

      it "should accept rows list" do
        @query.rows('[Product].children')
        assert_equal ['[Product].children'], @query.rows
      end

      it "should accept pages list" do
        @query.pages('[Product].children')
        assert_equal ['[Product].children'], @query.pages
      end
    end

    describe "crossjoin" do
      it "should do crossjoin of several dimensions" do
        @query.rows('[Product].children').crossjoin('[Customers].[Canada]', '[Customers].[USA]')
        assert_equal [:crossjoin, ['[Product].children'], ['[Customers].[Canada]', '[Customers].[USA]']], @query.rows
      end

      it "should do crossjoin passing array as first argument" do
        @query.rows('[Product].children').crossjoin(['[Customers].[Canada]', '[Customers].[USA]'])
        assert_equal [:crossjoin, ['[Product].children'], ['[Customers].[Canada]', '[Customers].[USA]']], @query.rows
      end
    end

    describe "nonempty_crossjoin" do
      it "should do nonempty_crossjoin of several dimensions" do
        @query.rows('[Product].children').nonempty_crossjoin('[Customers].[Canada]', '[Customers].[USA]')
        assert_equal [:nonempty_crossjoin, ['[Product].children'], ['[Customers].[Canada]', '[Customers].[USA]']], @query.rows
      end
    end

    describe "nonempty" do
      it "should limit to set of members with nonempty values" do
        @query.rows('[Product].children').nonempty
        assert_equal [:nonempty, ['[Product].children']], @query.rows
      end
    end

    describe "distinct" do
      it "should limit to set of distinct tuples" do
        @query.rows('[Product].children').distinct.nonempty.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]')
        assert_equal [:nonempty, [:distinct, ["[Product].children"]]], @query.rows
      end
    end

    describe "order" do
      it "should order by one measure" do
        @query.rows('[Product].children').order('[Measures].[Unit Sales]', :bdesc)
        assert_equal [:order, ['[Product].children'], '[Measures].[Unit Sales]', 'BDESC'], @query.rows
      end

      it "should order using String order direction" do
        @query.rows('[Product].children').order('[Measures].[Unit Sales]', 'DESC')
        assert_equal [:order, ['[Product].children'], '[Measures].[Unit Sales]', 'DESC'], @query.rows
      end

      it "should order by measure and other member" do
        @query.rows('[Product].children').order(['[Measures].[Unit Sales]', '[Customers].[USA]'], :basc)
        assert_equal [:order, ['[Product].children'], ['[Measures].[Unit Sales]', '[Customers].[USA]'], 'BASC'], @query.rows
      end
    end

    %w(top bottom).each do |extreme|
      describe extreme do
        it "should select #{extreme} count rows by measure" do
          @query.rows('[Product].children').send(:"#{extreme}_count", 5, '[Measures].[Unit Sales]')
          assert_equal [:"#{extreme}_count", ['[Product].children'], 5, '[Measures].[Unit Sales]'], @query.rows
        end

        it "should select #{extreme} count rows without measure" do
          @query.rows('[Product].children').send(:"#{extreme}_count", 5)
          assert_equal [:"#{extreme}_count", ['[Product].children'], 5], @query.rows
        end

        it "should select #{extreme} percent rows by measure" do
          @query.rows('[Product].children').send(:"#{extreme}_percent", 20, '[Measures].[Unit Sales]')
          assert_equal [:"#{extreme}_percent", ['[Product].children'], 20, '[Measures].[Unit Sales]'], @query.rows
        end

        it "should select #{extreme} sum rows by measure" do
          @query.rows('[Product].children').send(:"#{extreme}_sum", 1000, '[Measures].[Unit Sales]')
          assert_equal [:"#{extreme}_sum", ['[Product].children'], 1000, '[Measures].[Unit Sales]'], @query.rows
        end
      end
    end

    describe "hierarchize" do
      it "should hierarchize simple set" do
        @query.rows('[Customers].[Country].Members', '[Customers].[City].Members').hierarchize
        assert_equal [:hierarchize, ['[Customers].[Country].Members', '[Customers].[City].Members']], @query.rows
      end

      it "should hierarchize last set of crossjoin" do
        @query.rows('[Product].children').crossjoin('[Customers].[Country].Members', '[Customers].[City].Members').hierarchize
        assert_equal [:crossjoin, ['[Product].children'],
          [:hierarchize, ['[Customers].[Country].Members', '[Customers].[City].Members']]], @query.rows
      end

      it "should hierarchize last set of nonempty_crossjoin" do
        @query.rows('[Product].children').nonempty_crossjoin('[Customers].[Country].Members', '[Customers].[City].Members').
          hierarchize
        assert_equal [:nonempty_crossjoin, ['[Product].children'],
          [:hierarchize, ['[Customers].[Country].Members', '[Customers].[City].Members']]], @query.rows
      end

      it "should hierarchize all crossjoin" do
        @query.rows('[Product].children').crossjoin('[Customers].[Country].Members', '[Customers].[City].Members').hierarchize_all
        assert_equal [:hierarchize, [:crossjoin, ['[Product].children'],
          ['[Customers].[Country].Members', '[Customers].[City].Members']]], @query.rows
      end

      it "should hierarchize with POST" do
        @query.rows('[Customers].[Country].Members', '[Customers].[City].Members').hierarchize(:post)
        assert_equal [:hierarchize, ['[Customers].[Country].Members', '[Customers].[City].Members'], 'POST'], @query.rows
      end

    end

    describe "except" do
      it "should except one set from other" do
        @query.rows('[Customers].[Country].Members').except('[Customers].[USA]')
        assert_equal [:except, ['[Customers].[Country].Members'], ['[Customers].[USA]']], @query.rows
      end

      it "should except from last set of crossjoin" do
        @query.rows('[Product].children').crossjoin('[Customers].[Country].Members').except('[Customers].[USA]')
        assert_equal [:crossjoin, ['[Product].children'],
          [:except, ['[Customers].[Country].Members'], ['[Customers].[USA]']]], @query.rows
      end

      it "should except from last set of nonempty_crossjoin" do
        @query.rows('[Product].children').nonempty_crossjoin('[Customers].[Country].Members').except('[Customers].[USA]')
        assert_equal [:nonempty_crossjoin, ['[Product].children'],
          [:except, ['[Customers].[Country].Members'], ['[Customers].[USA]']]], @query.rows
      end
    end

    describe "filter" do
      it "should filter set by condition" do
        @query.rows('[Customers].[Country].Members').filter('[Measures].[Unit Sales] > 1000')
        assert_equal [:filter, ['[Customers].[Country].Members'], '[Measures].[Unit Sales] > 1000'], @query.rows
      end

      it "should filter using set alias" do
        @query.rows('[Customers].[Country].Members').filter('NOT ISEMPTY(S.CURRENT)', as: 'S')
        assert_equal [:filter, ['[Customers].[Country].Members'], 'NOT ISEMPTY(S.CURRENT)', 'S'], @query.rows
      end

      it "should filter last set of nonempty_crossjoin" do
        @query.rows('[Product].children').nonempty_crossjoin('[Customers].[Country].Members').
          filter_last("[Customers].CurrentMember.Name = 'USA'")
        assert_equal [:nonempty_crossjoin, ['[Product].children'],
          [:filter, ['[Customers].[Country].Members'], "[Customers].CurrentMember.Name = 'USA'"]], @query.rows
      end
    end

    describe "generate" do
      it "should generate new set" do
        @query.rows('[Customers].[Country].Members').generate('[Customers].CurrentMember')
        assert_equal [:generate, ['[Customers].[Country].Members'], ['[Customers].CurrentMember']], @query.rows
      end

      it "should generate new set with all option" do
        @query.rows('[Customers].[Country].Members').generate('[Customers].CurrentMember', :all)
        assert_equal [:generate, ['[Customers].[Country].Members'], ['[Customers].CurrentMember'], 'ALL'], @query.rows
      end
    end

    describe "where" do
      it "should accept conditions" do
        assert_same @query, @query.where('[Time].[2010].[Q1]', '[Customers].[USA].[CA]')
        assert_equal ['[Time].[2010].[Q1]', '[Customers].[USA].[CA]'], @query.where
      end

      it "should accept conditions as array" do
        @query.where(['[Time].[2010].[Q1]', '[Customers].[USA].[CA]'])
        assert_equal ['[Time].[2010].[Q1]', '[Customers].[USA].[CA]'], @query.where
      end

      it "should accept conditions with several method calls" do
        @query.where('[Time].[2010].[Q1]').where('[Customers].[USA].[CA]')
        assert_equal ['[Time].[2010].[Q1]', '[Customers].[USA].[CA]'], @query.where
      end

      it "should do crossjoin of where conditions" do
        @query.where('[Customers].[USA]').crossjoin('[Time].[2011].[Q1]', '[Time].[2011].[Q2]')
        assert_equal [:crossjoin, ['[Customers].[USA]'], ['[Time].[2011].[Q1]', '[Time].[2011].[Q2]']], @query.where
      end

      it "should do nonempty_crossjoin of where conditions" do
        @query.where('[Customers].[USA]').nonempty_crossjoin('[Time].[2011].[Q1]', '[Time].[2011].[Q2]')
        assert_equal [:nonempty_crossjoin, ['[Customers].[USA]'], ['[Time].[2011].[Q1]', '[Time].[2011].[Q2]']], @query.where
      end
    end

    describe "with member" do
      it "should accept definition" do
        assert_same @query, @query.with_member('[Measures].[ProfitPct]').
          as('Val((Measures.[Store Sales] - Measures.[Store Cost]) / Measures.[Store Sales])')
        assert_equal [
          [ :member, '[Measures].[ProfitPct]',
            'Val((Measures.[Store Sales] - Measures.[Store Cost]) / Measures.[Store Sales])'
          ]
        ], @query.with
      end

      it "should accept definition with additional parameters" do
        @query.with_member('[Measures].[ProfitPct]').
          as('Val((Measures.[Store Sales] - Measures.[Store Cost]) / Measures.[Store Sales])',
            solve_order: 1,
            format_string: 'Percent')
        assert_equal [
          [ :member, '[Measures].[ProfitPct]',
            'Val((Measures.[Store Sales] - Measures.[Store Cost]) / Measures.[Store Sales])',
            {solve_order: 1, format_string: 'Percent'}
          ]
        ], @query.with
      end
    end

    describe "with set" do
      it "should accept simple defition" do
        @query.with_set('SelectedRows').as('[Product].children')
        assert_equal [
          [ :set, 'SelectedRows',
            ['[Product].children']
          ]
        ], @query.with
      end

      it "should accept definition with crossjoin" do
        @query.with_set('SelectedRows').as('[Product].children').crossjoin('[Customers].[Canada]', '[Customers].[USA]')
        assert_equal [
          [ :set, 'SelectedRows',
            [:crossjoin, ['[Product].children'], ['[Customers].[Canada]', '[Customers].[USA]']]
          ]
        ], @query.with
      end

      it "should accept definition with nonempty_crossjoin" do
        @query.with_set('SelectedRows').as('[Product].children').nonempty_crossjoin('[Customers].[Canada]', '[Customers].[USA]')
        assert_equal [
          [ :set, 'SelectedRows',
            [:nonempty_crossjoin, ['[Product].children'], ['[Customers].[Canada]', '[Customers].[USA]']]
          ]
        ], @query.with
      end
    end

    describe "to MDX" do
      it "should return MDX query" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    [Product].children ON ROWS
              FROM  [Sales]
              WHERE ([Time].[2010].[Q1], [Customers].[USA].[CA])
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Product].children').
          where('[Time].[2010].[Q1]', '[Customers].[USA].[CA]').
          to_mdx
      end

      it "should return query with crossjoin" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    CROSSJOIN([Product].children, {[Customers].[Canada], [Customers].[USA]}) ON ROWS
              FROM  [Sales]
              WHERE ([Time].[2010].[Q1])
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Product].children').crossjoin('[Customers].[Canada]', '[Customers].[USA]').
          where('[Time].[2010].[Q1]').
          to_mdx
      end

      it "should return query with several crossjoins" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    CROSSJOIN(CROSSJOIN([Product].children, {[Customers].[Canada], [Customers].[USA]}),
                              {[Time].[2010].[Q1], [Time].[2010].[Q2]}) ON ROWS
              FROM  [Sales]
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Product].children').crossjoin('[Customers].[Canada]', '[Customers].[USA]').
          crossjoin('[Time].[2010].[Q1]', '[Time].[2010].[Q2]').
          to_mdx
      end

      it "should return query with crossjoin and nonempty" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    NON EMPTY CROSSJOIN([Product].children, {[Customers].[Canada], [Customers].[USA]}) ON ROWS
              FROM  [Sales]
              WHERE ([Time].[2010].[Q1])
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Product].children').crossjoin('[Customers].[Canada]', '[Customers].[USA]').nonempty.
          where('[Time].[2010].[Q1]').
          to_mdx
      end

      it "should return query with nonempty_crossjoin" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    NONEMPTYCROSSJOIN([Product].children, {[Customers].[Canada], [Customers].[USA]}) ON ROWS
              FROM  [Sales]
              WHERE ([Time].[2010].[Q1])
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Product].children').nonempty_crossjoin('[Customers].[Canada]', '[Customers].[USA]').
          where('[Time].[2010].[Q1]').
          to_mdx
      end

      it "should return query with where with several same dimension members" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    [Product].children ON ROWS
              FROM  [Sales]
              WHERE {[Customers].[Canada], [Customers].[USA]}
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Product].children').
          where('[Customers].[Canada]', '[Customers].[USA]').
          to_mdx
      end

      it "should return query with where with several different dimension members returned by function" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    [Product].children ON ROWS
              FROM  [Sales]
              WHERE (Head([Customers].Members).Item(0), Head([Gender].Members).Item(0))
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Product].children').
          where('Head([Customers].Members).Item(0)', 'Head([Gender].Members).Item(0)').
          to_mdx
      end

      it "should return query with where with crossjoin" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    [Product].children ON ROWS
              FROM  [Sales]
              WHERE CROSSJOIN({[Customers].[USA]}, {[Time].[2011].[Q1], [Time].[2011].[Q2]})
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Product].children').
          where('[Customers].[USA]').crossjoin('[Time].[2011].[Q1]', '[Time].[2011].[Q2]').
          to_mdx
      end

      it "should return query with where with nonempty_crossjoin" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    [Product].children ON ROWS
              FROM  [Sales]
              WHERE NONEMPTYCROSSJOIN({[Customers].[USA]}, {[Time].[2011].[Q1], [Time].[2011].[Q2]})
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Product].children').
          where('[Customers].[USA]').nonempty_crossjoin('[Time].[2011].[Q1]', '[Time].[2011].[Q2]').
          to_mdx
      end

      it "should return query with order by one measure" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    ORDER([Product].children, [Measures].[Unit Sales], BDESC) ON ROWS
              FROM  [Sales]
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Product].children').order('[Measures].[Unit Sales]', :bdesc).
          to_mdx
      end

      it "should return query with order by measure and other member" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    ORDER([Product].children, ([Measures].[Unit Sales], [Customers].[USA]), ASC) ON ROWS
              FROM  [Sales]
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Product].children').order(['[Measures].[Unit Sales]', '[Customers].[USA]'], :asc).
          to_mdx
      end

      %w(top bottom).each do |extreme|
        it "should return query with #{extreme} count by one measure" do
          assert_like <<~MDX,
              SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                      #{extreme.upcase}COUNT([Product].children, 5, [Measures].[Unit Sales]) ON ROWS
                FROM  [Sales]
            MDX
            @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
            rows('[Product].children').send(:"#{extreme}_count", 5, '[Measures].[Unit Sales]').
            to_mdx
        end

        it "should return query with #{extreme} count without measure" do
          assert_like <<~MDX,
              SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                      #{extreme.upcase}COUNT([Product].children, 5) ON ROWS
                FROM  [Sales]
            MDX
            @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
            rows('[Product].children').send(:"#{extreme}_count", 5).
            to_mdx
        end

        it "should return query with #{extreme} count by measure and other member" do
          assert_like <<~MDX,
              SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                      #{extreme.upcase}COUNT([Product].children, 5, ([Measures].[Unit Sales], [Customers].[USA])) ON ROWS
                FROM  [Sales]
            MDX
            @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
            rows('[Product].children').send(:"#{extreme}_count", 5, ['[Measures].[Unit Sales]', '[Customers].[USA]']).
            to_mdx
        end

        it "should return query with #{extreme} percent by one measure" do
          assert_like <<~MDX,
              SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                      #{extreme.upcase}PERCENT([Product].children, 20, [Measures].[Unit Sales]) ON ROWS
                FROM  [Sales]
            MDX
            @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
            rows('[Product].children').send(:"#{extreme}_percent", 20, '[Measures].[Unit Sales]').
            to_mdx
        end

        it "should return query with #{extreme} sum by one measure" do
          assert_like <<~MDX,
              SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                      #{extreme.upcase}SUM([Product].children, 1000, [Measures].[Unit Sales]) ON ROWS
                FROM  [Sales]
            MDX
            @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
            rows('[Product].children').send(:"#{extreme}_sum", 1000, '[Measures].[Unit Sales]').
            to_mdx
        end
      end

      it "should return query with hierarchize" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    HIERARCHIZE({[Customers].[Country].Members, [Customers].[City].Members}) ON ROWS
              FROM  [Sales]
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Customers].[Country].Members', '[Customers].[City].Members').hierarchize.
          to_mdx
      end

      it "should return query with hierarchize and order" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    HIERARCHIZE({[Customers].[Country].Members, [Customers].[City].Members}, POST) ON ROWS
              FROM  [Sales]
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Customers].[Country].Members', '[Customers].[City].Members').hierarchize(:post).
          to_mdx
      end

      it "should return query with except" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    EXCEPT([Customers].[Country].Members, {[Customers].[USA]}) ON ROWS
              FROM  [Sales]
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Customers].[Country].Members').except('[Customers].[USA]').
          to_mdx
      end

      it "should return query with filter" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    FILTER([Customers].[Country].Members, [Measures].[Unit Sales] > 1000) ON ROWS
              FROM  [Sales]
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Customers].[Country].Members').filter('[Measures].[Unit Sales] > 1000').
          to_mdx
      end

      it "should return query with filter and set alias" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    FILTER([Customers].[Country].Members AS S, NOT ISEMPTY(S.CURRENT)) ON ROWS
              FROM  [Sales]
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Customers].[Country].Members').filter('NOT ISEMPTY(S.CURRENT)', as: 'S').
          to_mdx
      end

      it "should return query with filter non-empty" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    FILTER([Customers].[Country].Members AS S, NOT ISEMPTY(S.CURRENT)) ON ROWS
              FROM  [Sales]
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Customers].[Country].Members').filter_nonempty.
          to_mdx
      end

      it "should return query with generate" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    GENERATE([Customers].[Country].Members, [Customers].CurrentMember) ON ROWS
              FROM  [Sales]
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Customers].[Country].Members').generate('[Customers].CurrentMember').
          to_mdx
      end

      it "should return query with generate all" do
        assert_like <<~MDX,
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    GENERATE([Customers].[Country].Members, [Customers].CurrentMember, ALL) ON ROWS
              FROM  [Sales]
          MDX
          @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Customers].[Country].Members').generate('[Customers].CurrentMember', :all).
          to_mdx
      end

      it "should return query including WITH MEMBER clause" do
        assert_like <<~MDX,
            WITH
               MEMBER [Measures].[ProfitPct] AS
               'Val((Measures.[Store Sales] - Measures.[Store Cost]) / Measures.[Store Sales])',
               SOLVE_ORDER = 1, FORMAT_STRING = 'Percent', $caption = 'Profit %'
               MEMBER [Measures].[ProfitValue] AS
               '[Measures].[Store Sales] * [Measures].[ProfitPct]',
               SOLVE_ORDER = 2, CELL_FORMATTER = 'rubyobj.Mondrian.OLAP.Schema.CellFormatter.CurrencyFormatterUdf'
            SELECT  {[Measures].[Unit Sales], [Measures].[Store Sales]} ON COLUMNS,
                    [Product].children ON ROWS
              FROM  [Sales]
              WHERE ([Time].[2010].[Q1], [Customers].[USA].[CA])
          MDX
          @query.
          with_member('[Measures].[ProfitPct]').
            as('Val((Measures.[Store Sales] - Measures.[Store Cost]) / Measures.[Store Sales])',
              solve_order: 1, format_string: 'Percent', caption: 'Profit %').
          with_member('[Measures].[ProfitValue]').
            as('[Measures].[Store Sales] * [Measures].[ProfitPct]',
              solve_order: 2, cell_formatter: 'CurrencyFormatter').
          columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Product].children').
          where('[Time].[2010].[Q1]', '[Customers].[USA].[CA]').
          to_mdx
      end

      it "should return query including WITH SET clause" do
        assert_like <<~MDX,
            WITH
               SET CrossJoinSet AS 'CROSSJOIN([Product].children, {[Customers].[Canada], [Customers].[USA]})'
               SET MemberSet AS '{[Product].[All Products]}'
               SET FunctionSet AS '[Product].AllMembers'
               SET ItemSet AS '{[Product].AllMembers.Item(0)}'
               SET DefaultMemberSet AS '{[Product].DefaultMember}'
               MEMBER [Measures].[Profit] AS
               '[Measures].[Store Sales] - [Measures].[Store Cost]'
            SELECT  {[Measures].[Profit]} ON COLUMNS,
                    CrossJoinSet ON ROWS
              FROM  [Sales]
          MDX
          @query.with_set('CrossJoinSet').
            as('[Product].children').crossjoin('[Customers].[Canada]', '[Customers].[USA]').
          with_set('MemberSet').as('[Product].[All Products]').
          with_set('FunctionSet').as('[Product].AllMembers').
          with_set('ItemSet').as('[Product].AllMembers.Item(0)').
          with_set('DefaultMemberSet').as('[Product].DefaultMember').
          with_member('[Measures].[Profit]').
            as('[Measures].[Store Sales] - [Measures].[Store Cost]').
          columns('[Measures].[Profit]').
          rows('CrossJoinSet').
          to_mdx
      end
    end

    describe "execute" do
      it "should return result" do
        result = @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Product].children').
          where('[Time].[2010].[Q1]', '[Customers].[USA].[CA]').
          execute
        assert_equal sql_select_numbers(@sql_select), result.values
      end

      it "should not fail without columns" do
        result = @query.rows('[Product].DefaultMember').execute
        assert_equal [[]], result.values
      end
    end

    describe "result HTML formatting" do
      it "should format result" do
        result = @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
          rows('[Product].children').
          where('[Time].[2010].[Q1]', '[Customers].[USA].[CA]').
          execute
        assert_equal (sql_select_numbers(@sql_select).size + 1), Nokogiri::HTML.fragment(result.to_html).css('tr').size
      end
    end

  end

  describe "errors" do
    before do
      @query = @olap.from('Sales')
    end

    it "should raise error when invalid MDX statement" do
      error = assert_raises(Mondrian::OLAP::Error) {
        @olap.execute "SELECT dummy FROM"
      }
      assert_kind_of Mondrian::OLAP::Error, error
      assert_equal 'org.olap4j.OlapException: mondrian gave exception while parsing query', error.message
      assert_equal "Syntax error at line 1, column 14, token 'FROM'", error.root_cause_message
    end

    it "should raise error when invalid MDX object" do
      error = assert_raises(Mondrian::OLAP::Error) {
        @query.columns('[Measures].[Dummy]').execute
      }
      assert_kind_of Mondrian::OLAP::Error, error
      assert_equal 'org.olap4j.OlapException: mondrian gave exception while parsing query', error.message
      assert_equal "MDX object '[Measures].[Dummy]' not found in cube 'Sales'", error.root_cause_message
    end

    it "should raise error when invalid formula" do
      error = assert_raises(Mondrian::OLAP::Error) {
        @query.with_member('[Measures].[Dummy]').as('Dummy(123)').
          columns('[Measures].[Dummy]').execute
      }
      assert_kind_of Mondrian::OLAP::Error, error
      assert_equal 'org.olap4j.OlapException: mondrian gave exception while parsing query', error.message
      assert_equal "No function matches signature 'Dummy(<Numeric Expression>)'", error.root_cause_message
    end

    it "should raise error when TokenMgrError is raised" do
      error = assert_raises(Mondrian::OLAP::Error) {
        @query.with_member('[Measures].[Dummy]').as('[Measures].[Store Sales]]').
          columns('[Measures].[Dummy]').execute
      }
      assert_kind_of Mondrian::OLAP::Error, error
      assert_match /mondrian\.parser\.TokenMgrError/, error.message
      assert_match /Lexical error/, error.root_cause_message
    end

  end

  describe "drill through cell" do
    before(:all) do
      @query = @olap.from('Sales')
      @result = @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
        rows('[Product].children').
        where('[Time].[2010].[Q1]', '[Customers].[USA].[CA]').
        execute
      @drill_through = @result.drill_through(row: 0, column: 0)
      # Ensure that column metadata are loaded before loading rows and closing result set, as tests are executed in random order.
      @drill_through.column_types
      @drill_through.column_names
      @drill_through.table_names
      @drill_through.column_labels
    end

    if MONDRIAN_DRIVER == 'mysql'
      it "should return column types" do
        assert_equal [
          :INT, :VARCHAR, :INT, :INT, :INT,
          :VARCHAR, :VARCHAR, :VARCHAR, :VARCHAR, :VARCHAR, :VARCHAR,
          :VARCHAR, :VARCHAR, :VARCHAR, :BIGINT,
          :VARCHAR,
          :DECIMAL
        ], @drill_through.column_types
      end
    end

    if %w(mysql postgresql).include? MONDRIAN_DRIVER
      it "should return column names" do
        # ignore calculated customer full name column name which is shown differently on each database
        assert_equal %w(
          the_year quarter month_of_year week_of_year day_of_month
          product_family product_department product_category product_subcategory brand_name product_name
          state_province city
        ), @drill_through.column_names[0..12]
        assert_equal %w(
          id gender unit_sales
        ), @drill_through.column_names[14..16]
      end

      it "should return table names" do
        # ignore calculated customer full name column name which is shown differently on each database
        assert_equal [
          "time", "time", "time", "time", "time",
          "product_classes", "product_classes", "product_classes", "product_classes", "products", "products",
          "customers", "customers"
        ], @drill_through.table_names[0..12]
        assert_equal [
          "customers", "customers", "sales"
        ], @drill_through.table_names[14..16]
      end
    end

    it "should return column labels" do
      assert_equal [
        "Year", "Quarter", "Month", "Week", "Day",
        "Product Family", "Product Department", "Product Category", "Product Subcategory", "Brand Name", "Product Name",
        "State Province", "City", "Name", "Name (Key)",
        "Gender",
        "Unit Sales"
      ], @drill_through.column_labels
    end

    it "should return row values" do
      assert_equal 15, @drill_through.rows.size # number of generated test rows
    end

    it "should return correct row value types" do
      expected_value_types =
        case MONDRIAN_DRIVER
        when "oracle"
          [
            BigDecimal, String, BigDecimal, BigDecimal, BigDecimal,
            String, String, String, String, String, String,
            String, String, String, BigDecimal,
            String,
            BigDecimal
          ]
        else
          [
            Integer, String, Integer, Integer, Integer,
            String, String, String, String, String, String,
            String, String, String, Integer,
            String,
            BigDecimal
          ]
        end

      @drill_through.rows.first.each_with_index do |value, i|
        assert_kind_of expected_value_types[i], value
      end
    end

    it "should return only specified max rows" do
      drill_through = @result.drill_through(row: 0, column: 0, max_rows: 10)
      assert_equal 10, drill_through.rows.size
    end
  end

  describe "drill through cell with return" do
    before(:all) do
      @query = @olap.from('Sales')
      @result = @query.columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
        rows('[Product].children').
        where('[Time].[2010].[Q1]', '[Time].[2010].[Q2]').
        execute
    end

    it "should return only specified fields in specified order" do
      @drill_through = @result.drill_through(row: 0, column: 0, return: [
        '[Time].[Month]',
        '[Customers].[City]',
        '[Product].[Product Family]',
        '[Measures].[Unit Sales]', '[Measures].[Store Sales]'
      ])
      assert_equal [
        "Month (Key)",
        "City (Key)",
        "Product Family (Key)",
        "Unit Sales", "Store Sales"
      ], @drill_through.column_labels
    end

    it "should return rows also for field dimension that is not present in the report query" do
      result = @olap.from('Sales').columns('[Measures].[Unit Sales]').rows('[Customers].[Canada].[BC].[Burnaby]').execute
      drill_through = result.drill_through(row: 0, column: 0, return: ["[Product].[Product Family]"])
      assert_equal @sql.select_rows(<<~SQL), drill_through.rows
        SELECT
          product_classes.product_family
        FROM
          sales,
          products,
          product_classes,
          customers
        WHERE
          products.product_class_id = product_classes.id AND
          sales.product_id = products.id AND
          sales.customer_id = customers.id AND
          customers.country = 'Canada' AND customers.state_province = 'BC' AND customers.city = 'Burnaby'
      SQL
    end

    it "should return only nonempty measures" do
      @drill_through = @result.drill_through(row: 0, column: 0,
        return: "[Measures].[Unit Sales], [Measures].[Store Sales]",
        nonempty: "[Measures].[Unit Sales]"
      )
      assert_equal [
        "Unit Sales", "Store Sales"
      ], @drill_through.column_labels
      assert_equal true, @drill_through.rows.all? { |r| r.any? { |c| c } }
    end

    it "should return a property name with quote characters as one column alias without the quote characters" do
      quote = @olap.raw_mondrian_connection.getSchema.getDialect.getQuoteIdentifierString
      drill_through = @result.drill_through(row: 0, column: 0, max_rows: 1,
        return: ["Property([Customers].[Name], '#{quote}a#{quote}, 1 AS #{quote}b#{quote}')"])
      assert_equal ['a, 1 AS b'], drill_through.column_labels
    end

    it "should return a property name with a backslash as one column alias without the backslash" do
      # ClickHouse would read the backslash as an escape of the closing quote of the first alias.
      drill_through = @result.drill_through(row: 0, column: 0, max_rows: 1,
        return: ["Property([Customers].[Name], 'a\\')", "Property([Customers].[Name], ', 1 AS b')"])
      assert_equal ['a', ', 1 AS b'], drill_through.column_labels
    end

    it "should return member name and property values" do
      @drill_through = @result.drill_through(row: 0, column: 0,
        return: [
          "Name([Customers].[Name])",
          "Property([Customers].[Name], 'Gender')",
          "Property([Customers].[Name], 'Description')",
          "Property([Customers].[Name], 'Non-existing property name')"
        ]
      )
      assert_equal [
        "Name", "Gender", "Description",
        "Non-existing property name"
      ], @drill_through.column_labels
      assert_equal @sql.select_rows(<<~SQL), @drill_through.rows
        SELECT
          customers.fullname,
          customers.gender,
          customers.description,
          '' as non_existing
        FROM
          sales,
          customers,
          time,
          products,
          product_classes
        WHERE
          (time.quarter = 'Q1' OR time.quarter = 'Q2') AND
          time.the_year = 2010 AND
          product_classes.product_family = 'Drink' AND
          products.product_class_id = product_classes.id AND
          sales.product_id = products.id AND
          sales.time_id = time.id AND
          customers.id = sales.customer_id
        ORDER BY
          customers.fullname,
          customers.gender,
          customers.description
      SQL
    end

    it "should group by" do
      @drill_through = @result.drill_through(row: 0, column: 0,
        return: [
          "[Product].[Product Family]",
          "[Measures].[Unit Sales]",
          "[Measures].[Store Cost]"
        ],
        group_by: true
      )
      assert_equal [ "Product Family (Key)", "Unit Sales", "Store Cost" ], @drill_through.column_labels
      assert_equal @sql.select_rows(<<~SQL), @drill_through.rows
        SELECT
          product_classes.product_family,
          SUM(sales.unit_sales) AS unit_sales,
          SUM(sales.store_cost) AS store_cost
        FROM
          sales,
          time,
          products,
          product_classes
        WHERE
          (time.quarter = 'Q1' OR time.quarter = 'Q2') AND
          time.the_year = 2010 AND
          product_classes.product_family = 'Drink' AND
          products.product_class_id = product_classes.id AND
          sales.product_id = products.id AND
          sales.time_id = time.id
        GROUP BY
          product_classes.product_family
      SQL
    end
  end

  describe "drill through cell with return and role restrictions" do
    before(:all) do
      @olap.role_name = "Mexico manager"
      @query = @olap.from('Sales')
      @result = @query.columns('[Measures].[Unit Sales]').
        rows('[Customers].[All Customers]').
        execute
      @drill_through = @result.drill_through(
        row: 0,
        column: 0,
        return: ['[Customers].[Country]', '[Measures].[Unit Sales]'],
        max_rows: 10
      )
    end

    after(:all) do
      @olap.role_name = nil
    end

    it "should return data according to role restriction" do
      assert_equal true, @drill_through.rows.all? { |r| r.first == "Mexico" }
    end

    it "should return only specified max rows" do
      assert_equal 10, @drill_through.rows.size
    end
  end

  describe "drill through cell with a role restriction omitted from the return fields" do
    after(:all) do
      @olap.role_name = nil
    end

    def sales_drill_through(role_name, params = {})
      @olap.role_name = role_name
      result = @olap.from('Sales').columns('[Measures].[Unit Sales]').rows('[Customers].[All Customers]').execute
      result.drill_through(params.merge(row: 0, column: 0))
    end

    it "should filter rows by a role restriction that is not in the return fields" do
      return_fields = ['[Product].[Product Family]', '[Measures].[Unit Sales]']
      restricted_rows = sales_drill_through("Mexico manager", return: return_fields).rows.size
      unrestricted_rows = sales_drill_through(nil, return: return_fields).rows.size
      assert restricted_rows > 0
      assert restricted_rows < unrestricted_rows,
        "expected role to filter rows (#{restricted_rows}) below unrestricted (#{unrestricted_rows})"
    end

    it "should filter rows by a role restriction without return fields" do
      drill_through = sales_drill_through("Mexico manager")
      country_index = drill_through.column_labels.index('Country')
      rows = drill_through.rows
      refute_empty rows
      assert rows.all? { |row| row[country_index] == 'Mexico' }
    end
  end

  describe "drill through cell with a role" do
    after(:each) do
      @role_olap&.close
    end

    # Connects to the test schema with an added role and uses this role.
    def connect_with_role(catalog_content: File.read(CATALOG_FILE), &grants)
      @role_olap&.close
      role_name = 'Drill through role'
      role_xml = Nokogiri::XML(Mondrian::OLAP::Schema::Role.new(role_name, &grants).to_xml).root.to_xml
      catalog_content = catalog_content.sub('</Schema>', "#{role_xml}\n</Schema>")
      @role_olap = Mondrian::OLAP::Connection.create(CONNECTION_PARAMS.merge(catalog_content: catalog_content))
      @role_olap.role_name = role_name
    end

    def connect_with_sales_role(catalog_content: File.read(CATALOG_FILE), &cube_grants)
      connect_with_role(catalog_content: catalog_content) do
        schema_grant access: 'none' do
          cube_grant cube: 'Sales', access: 'all', &cube_grants
        end
      end
    end

    def sales_result(olap = @role_olap)
      olap.from('Sales').columns('[Measures].[Unit Sales]').rows('[Customers].[All Customers]').execute
    end

    # Returns the drill through rows and the executed drill through SQL statement.
    def drill_through_rows_and_sql(result, params)
      execute_sql = Mondrian::OLAP::Result::DrillThrough.method(:execute_drill_through_sql)
      drill_through_sql = nil
      capture_sql = lambda do |rolap_result, sql, max_rows|
        drill_through_sql = sql
        execute_sql.call(rolap_result, sql, max_rows)
      end
      rows = Mondrian::OLAP::Result::DrillThrough.stub(:execute_drill_through_sql, capture_sql) do
        result.drill_through(params).rows
      end
      [rows, drill_through_sql]
    end

    it "should return the return fields the role denies without values" do
      connect_with_sales_role do
        dimension_grant dimension: '[Gender]', access: 'none'
        hierarchy_grant hierarchy: '[Measures]', access: 'custom' do
          member_grant member: '[Measures].[Unit Sales]', access: 'all'
        end
      end
      drill_through = sales_result.drill_through(row: 0, column: 0, max_rows: 5,
        return: ['[Gender].[Gender]', '[Product].[Product Family]', '[measures].[Store Sales]', '[Measures].[Unit Sales]'])
      assert_equal ['Gender (Key)', 'Product Family (Key)', 'Store Sales', 'Unit Sales'], drill_through.column_labels
      rows = drill_through.rows
      assert_equal 5, rows.size
      assert_equal [[nil, nil]], rows.map { |row| row.values_at(0, 2) }.uniq
      assert rows.none? { |row| row[1].nil? || row[3].nil? }
    end

    it "should not select the rows by the nonempty fields the role denies" do
      connect_with_sales_role do
        hierarchy_grant hierarchy: '[Measures]', access: 'custom' do
          member_grant member: '[Measures].[Unit Sales]', access: 'all'
        end
      end
      result = sales_result
      nonempty_rows = lambda do |nonempty_fields|
        result.drill_through(row: 0, column: 0, return: ['[Measures].[Unit Sales]'], nonempty: nonempty_fields).rows
      end
      unit_sales_rows = nonempty_rows.call(['[Measures].[Unit Sales]'])
      refute_empty unit_sales_rows
      assert_equal unit_sales_rows, nonempty_rows.call(['[Measures].[Unit Sales]', '[Measures].[Store Sales]'])
    end

    it "should return only the accessible levels and measures without return fields" do
      unrestricted_labels = sales_result(@olap).drill_through(row: 0, column: 0, max_rows: 1).column_labels
      refute_empty unrestricted_labels.grep(/Gender/)

      connect_with_sales_role do
        dimension_grant dimension: '[Gender]', access: 'none'
        hierarchy_grant hierarchy: '[Customers]', access: 'custom' do
          member_grant member: '[Customers].[Mexico]', access: 'all'
        end
      end
      drill_through = sales_result.drill_through(row: 0, column: 0, max_rows: 5)
      labels = drill_through.column_labels
      assert_equal unrestricted_labels - ['Gender'], labels
      rows = drill_through.rows
      assert_equal 5, rows.size
      assert rows.all? { |row| row[labels.index('Country')] == 'Mexico' }
      assert_equal labels, sales_result.drill_through(row: 0, column: 0, max_rows: 1, return: '').column_labels
    end

    it "should return the default fields of the cell like Mondrian" do
      california_result = lambda do |olap|
        olap.from('Sales').columns('[Measures].[Unit Sales]').where('[Customers].[USA].[CA]').execute
      end
      unrestricted_labels = california_result.call(@olap).drill_through(row: 0, column: 0, max_rows: 1).column_labels
      refute_includes unrestricted_labels, 'Country'
      connect_with_sales_role do
        dimension_grant dimension: '[Gender]', access: 'none'
      end
      labels = california_result.call(@role_olap).drill_through(row: 0, column: 0, max_rows: 1).column_labels
      assert_equal unrestricted_labels - ['Gender'], labels
    end

    it "should return the default fields of a compound slicer cell like Mondrian" do
      compound_slicer_labels = lambda do |olap|
        result = olap.execute(<<~MDX)
          SELECT {[Measures].[Unit Sales]} ON COLUMNS FROM [Sales] WHERE {[Customers].[USA].[CA], [Customers].[USA].[OR]}
        MDX
        result.drill_through(row: 0, column: 0, max_rows: 1).column_labels
      end
      unrestricted_labels = compound_slicer_labels.call(@olap)
      assert_includes unrestricted_labels, 'Country'
      connect_with_sales_role do
        dimension_grant dimension: '[Gender]', access: 'none'
      end
      assert_equal unrestricted_labels - ['Gender'], compound_slicer_labels.call(@role_olap)
    end

    it "should return the first stored measure for a cell of a calculated measure like Mondrian" do
      double_sales_result = lambda do |olap|
        olap.from('Sales').with_member('[Measures].[Double Unit Sales]').as('[Measures].[Unit Sales] * 2').
          columns('[Measures].[Double Unit Sales]').execute
      end
      unrestricted_labels = double_sales_result.call(@olap).drill_through(row: 0, column: 0, max_rows: 1).column_labels
      assert_equal 'Unit Sales', unrestricted_labels.last
      connect_with_sales_role do
        dimension_grant dimension: '[Gender]', access: 'none'
      end
      labels = double_sales_result.call(@role_olap).drill_through(row: 0, column: 0, max_rows: 1).column_labels
      assert_equal unrestricted_labels - ['Gender'], labels
    end

    it "should return only the accessible default fields for a return string without fields" do
      connect_with_sales_role do
        dimension_grant dimension: '[Gender]', access: 'none'
      end
      default_labels = sales_result.drill_through(row: 0, column: 0, max_rows: 1).column_labels
      refute_includes default_labels, 'Gender'
      assert_equal default_labels, sales_result.drill_through(row: 0, column: 0, max_rows: 1, return: ',,,').column_labels
    end

    it "should not group the rows without return fields" do
      connect_with_sales_role do
        hierarchy_grant hierarchy: '[Customers]', access: 'custom' do
          member_grant member: '[Customers].[Mexico]', access: 'all'
        end
      end
      rows, drill_through_sql = drill_through_rows_and_sql(sales_result, row: 0, column: 0, group_by: true)
      refute_empty rows
      refute_match(/ group by /i, drill_through_sql)
    end

    it "should limit the rows of a returned level to the granted descendants" do
      connect_with_sales_role do
        hierarchy_grant hierarchy: '[Customers]', access: 'custom' do
          member_grant member: '[Customers].[USA].[CA]', access: 'all'
        end
      end
      # The returned country USA is visible under the role, but only its California rows are granted.
      rows = sales_result.drill_through(row: 0, column: 0, max_rows: 10,
        return: ['[Customers].[Country]', '[Customers].[State Province]', '[Measures].[Unit Sales]']).rows
      assert_equal 10, rows.size
      assert rows.all? { |row| row[0, 2] == ['USA', 'CA'] }
    end

    it "should filter rows by a hierarchy grant with a bottom level" do
      connect_with_sales_role do
        hierarchy_grant hierarchy: '[Customers]', access: 'custom', bottom_level: '[Customers].[State Province]' do
          member_grant member: '[Customers].[USA]', access: 'all'
        end
      end
      rows = sales_result.drill_through(row: 0, column: 0, group_by: true,
        return: ['[Customers].[Country]', '[Measures].[Unit Sales]']).rows
      assert_equal ['USA'], rows.map(&:first)
    end

    it "should not limit rows in SQL when the hierarchy grant denies no member" do
      connect_with_sales_role do
        hierarchy_grant hierarchy: '[Customers]', access: 'custom', top_level: '[Customers].[City]'
      end
      result = @role_olap.from('Sales').columns('[Measures].[Unit Sales]').rows('[Customers].[USA].[CA].[Altadena]').execute
      rows, drill_through_sql = drill_through_rows_and_sql(result,
        row: 0, column: 0, return: ['[Customers].[City]', '[Measures].[Unit Sales]'])
      refute_empty rows
      refute_match(/ OR /, drill_through_sql)
    end

    it "should not limit rows in SQL when the hierarchy grant grants the all member" do
      connect_with_sales_role do
        hierarchy_grant hierarchy: '[Customers]', access: 'custom', bottom_level: '[Customers].[State Province]' do
          member_grant member: '[Customers].[All Customers]', access: 'all'
        end
      end
      rows, drill_through_sql = drill_through_rows_and_sql(sales_result,
        row: 0, column: 0, max_rows: 5, return: ['[Product].[Product Family]', '[Measures].[Unit Sales]'])
      assert_equal 5, rows.size
      refute_match(/customers/i, drill_through_sql)
    end

    it "should group rows by the return fields when the role limits a hierarchy not returned" do
      connect_with_sales_role do
        hierarchy_grant hierarchy: '[Customers]', access: 'custom' do
          member_grant member: '[Customers].[USA]', access: 'all'
          member_grant member: '[Customers].[USA].[CA]', access: 'none'
        end
      end
      drill_through = sales_result.drill_through(row: 0, column: 0,
        return: ['[Product].[Product Family]', '[Measures].[Unit Sales]'], group_by: true)
      assert_equal @sql.select_rows(<<~SQL), drill_through.rows
        SELECT
          product_classes.product_family,
          SUM(sales.unit_sales) AS unit_sales
        FROM
          sales,
          products,
          product_classes,
          customers
        WHERE
          products.product_class_id = product_classes.id AND
          sales.product_id = products.id AND
          customers.id = sales.customer_id AND
          customers.country = 'USA' AND
          customers.state_province <> 'CA'
        GROUP BY
          product_classes.product_family
        ORDER BY
          product_classes.product_family
      SQL
    end

    it "should return the rows of a bottom level member with a denied descendant only with the full rollup policy" do
      unrestricted_california_sales =
        @olap.from('Sales').columns('[Measures].[Unit Sales]').rows('[Customers].[USA].[CA]').execute.values.first.first
      california_rows = lambda do |rollup_policy|
        connect_with_sales_role do
          hierarchy_grant hierarchy: '[Customers]', access: 'custom', bottom_level: '[Customers].[State Province]',
                          rollup_policy: rollup_policy do
            member_grant member: '[Customers].[USA].[CA]', access: 'all'
            member_grant member: '[Customers].[USA].[CA].[Los Angeles]', access: 'none'
          end
        end
        sales_result.drill_through(row: 0, column: 0,
          return: ['[Customers].[State Province]', '[Measures].[Unit Sales]'], group_by: true).rows
      end
      # The full rollup policy includes the denied city in the California cell value, so its rows are returned too.
      assert_equal [['CA', unrestricted_california_sales]],
        california_rows.call('full').map { |state, unit_sales| [state, unit_sales.to_f] }
      # The partial and hidden rollup policies show an empty California cell value.
      assert_empty california_rows.call('partial')
      assert_empty california_rows.call('hidden')
    end

    it "should return the fact rows without a member of the hierarchy only with the full rollup policy" do
      skip "ClickHouse stores a NULL foreign key as 0 in the non-Nullable test columns" if MONDRIAN_DRIVER == 'clickhouse'
      mexico_rows_count = @sql.select_value(<<~SQL).to_i
        SELECT COUNT(*) FROM sales, customers WHERE sales.customer_id = customers.id AND customers.country = 'Mexico'
      SQL
      @sql.execute("INSERT INTO sales (product_id, time_id, customer_id, unit_sales) VALUES (1, 1, NULL, 1)")
      mexico_rows = lambda do |rollup_policy|
        connect_with_sales_role do
          hierarchy_grant hierarchy: '[Customers]', access: 'custom', rollup_policy: rollup_policy do
            member_grant member: '[Customers].[Mexico]', access: 'all'
          end
        end
        sales_result.drill_through(row: 0, column: 0, return: ['[Customers].[Country]', '[Measures].[Unit Sales]']).rows
      end
      # The all member cell value of the full rollup policy includes the fact row without a customer.
      assert_equal [nil] + ['Mexico'] * mexico_rows_count, mexico_rows.call('full').map(&:first).sort_by(&:to_s)
      assert_equal ['Mexico'] * mexico_rows_count, mexico_rows.call('partial').map(&:first)
    ensure
      @sql.execute("DELETE FROM sales WHERE customer_id IS NULL")
    end

    it "should match the granted members with the same parent by one key list" do
      connect_with_sales_role do
        hierarchy_grant hierarchy: '[Customers]', access: 'custom' do
          %w(CA OR WA).each do |state|
            member_grant member: "[Customers].[USA].[#{state}]", access: 'all'
          end
          member_grant member: '[Customers].[USA].[CA].[Altadena]', access: 'none'
        end
      end
      rows, drill_through_sql = drill_through_rows_and_sql(sales_result, row: 0, column: 0, group_by: true,
        return: ['[Customers].[State Province]', '[Customers].[City]', '[Measures].[Unit Sales]'])
      assert_match(/state_province\W* IN \(N?'OR', N?'WA'\)/i, drill_through_sql)
      assert_equal @sql.select_rows(<<~SQL), rows
        SELECT
          customers.state_province,
          customers.city,
          SUM(sales.unit_sales) AS unit_sales
        FROM
          sales,
          customers
        WHERE
          customers.id = sales.customer_id AND
          customers.country = 'USA' AND
          customers.state_province IN ('CA', 'OR', 'WA') AND
          (customers.state_province <> 'CA' OR customers.city <> 'Altadena')
        GROUP BY
          customers.state_province,
          customers.city
        ORDER BY
          customers.state_province,
          customers.city
      SQL
    end

    it "should drill through with the role of the query execution" do
      connect_with_sales_role do
        hierarchy_grant hierarchy: '[Customers]', access: 'custom' do
          member_grant member: '[Customers].[USA].[CA]', access: 'all'
        end
      end
      result = sales_result
      @role_olap.role_name = nil
      rows = result.drill_through(row: 0, column: 0, return: ['[Customers].[State Province]'], group_by: true).rows
      assert_equal [['CA']], rows
    end

    it "should apply the role to a drill through statement" do
      unrestricted_query = @olap.from('Sales').columns('[Measures].[Unit Sales]').rows('[Product].children')
      return_fields = ['[Measures].[Unit Sales]', '[Customers].[Name]', '[Customers].[State Province]']
      unrestricted_labels = unrestricted_query.execute_drill_through(max_rows: 1, return: return_fields).column_labels
      unrestricted_default_labels = unrestricted_query.execute_drill_through(max_rows: 1).column_labels

      connect_with_sales_role do
        dimension_grant dimension: '[Gender]', access: 'none'
        hierarchy_grant hierarchy: '[Customers]', access: 'custom' do
          member_grant member: '[Customers].[USA].[CA]', access: 'all'
        end
      end
      query = @role_olap.from('Sales').columns('[Measures].[Unit Sales]').rows('[Product].children')
      drill_through = query.execute_drill_through(return: return_fields)
      assert_equal unrestricted_labels, drill_through.column_labels
      rows = drill_through.rows
      refute_empty rows
      state_index = unrestricted_labels.index('State Province')
      assert rows.all? { |row| row[state_index] == 'CA' }

      default_drill_through = query.execute_drill_through(max_rows: 5)
      assert_equal unrestricted_default_labels - ['Gender'], default_drill_through.column_labels
      assert_equal 5, default_drill_through.rows.size

      gender_drill_through = query.execute_drill_through(max_rows: 5, return: ['[Gender].[Gender]'])
      assert_equal ['Gender'], gender_drill_through.column_labels
      assert_equal [[nil]], gender_drill_through.rows.uniq
      error = assert_raises(ArgumentError) { query.execute_drill_through(return: ['[Customers].[USA].[CA]']) }
      assert_match(/should be level or measure/, error.message)
    end

    it "should raise the Mondrian error when the drill through statement cell cannot be drilled through" do
      mdx = <<~MDX
        DRILLTHROUGH
        WITH MEMBER [Time].[H1] AS 'Aggregate({[Time].[2010].[Q1], [Time].[2010].[Q2]})'
        SELECT {[Measures].[Unit Sales]} ON COLUMNS FROM [Sales] WHERE ([Time].[H1])
      MDX
      unrestricted_error = assert_raises(Mondrian::OLAP::Error) { @olap.execute_drill_through(mdx) }

      connect_with_sales_role do
        hierarchy_grant hierarchy: '[Customers]', access: 'custom' do
          member_grant member: '[Customers].[USA].[CA]', access: 'all'
        end
      end
      error = assert_raises(Mondrian::OLAP::Error) { @role_olap.execute_drill_through(mdx) }
      assert_equal unrestricted_error.message, error.message
    end

    def connect_with_drink_role
      connect_with_role do
        schema_grant access: 'none' do
          cube_grant cube: 'Warehouse', access: 'all'
          cube_grant cube: 'Sales and Warehouse', access: 'all' do
            hierarchy_grant hierarchy: '[Product]', access: 'custom' do
              member_grant member: '[Product].[Drink]', access: 'all'
            end
          end
        end
      end
    end

    it "should return the fields of another cube of a virtual cube like Mondrian in a drill through statement" do
      return_fields = [
        '[Customers].[City]', '[Product].[Product Family]', '[Measures].[Unit Sales]', '[Measures].[Units Shipped]',
        '[Time].[Month]'
      ]
      unrestricted_labels = @olap.from('Sales and Warehouse').columns('[Measures].[Units Shipped]').
        execute_drill_through(max_rows: 1, return: return_fields).column_labels
      connect_with_drink_role
      drill_through = @role_olap.from('Sales and Warehouse').columns('[Measures].[Units Shipped]').
        execute_drill_through(max_rows: 5, return: return_fields)
      # Mondrian returns the fields of the Sales cube last and without values.
      assert_equal unrestricted_labels, drill_through.column_labels
      assert_equal ['Month', 'Product Family', 'Units Shipped', 'City', 'Unit Sales'], unrestricted_labels
      rows = drill_through.rows
      assert_equal 5, rows.size
      assert_equal [['Drink', nil, nil]], rows.map { |row| [row[1], row[3], row[4]] }.uniq
    end

    it "should return the default fields of the drill through cube of a virtual cube" do
      warehouse_result = lambda do |olap|
        olap.from('Sales and Warehouse').columns('[Measures].[Units Shipped]').rows('[Product].[All Products]').execute
      end
      unrestricted_labels = warehouse_result.call(@olap).drill_through(row: 0, column: 0, max_rows: 1).column_labels
      connect_with_drink_role
      drill_through = warehouse_result.call(@role_olap).drill_through(row: 0, column: 0, max_rows: 5)
      # The Customers levels of the Sales cube are not returned as empty columns.
      assert_equal unrestricted_labels, drill_through.column_labels
      rows = drill_through.rows
      assert_equal 5, rows.size
      assert rows.all? { |row| row[unrestricted_labels.index('Product Family')] == 'Drink' }
    end

    it "should raise the error of Mondrian for a calculated measure of two cubes of a virtual cube without return fields" do
      sales_and_shipments_result = lambda do |olap|
        olap.from('Sales and Warehouse').
          with_member('[Measures].[Sales and Shipments]').as('[Measures].[Unit Sales] + [Measures].[Units Shipped]').
          columns('[Measures].[Sales and Shipments]').execute
      end
      assert_raises(ArgumentError) { sales_and_shipments_result.call(@olap).drill_through(row: 0, column: 0, return: []) }
      connect_with_drink_role
      assert_raises(ArgumentError) { sales_and_shipments_result.call(@role_olap).drill_through(row: 0, column: 0, return: []) }
    end

    it "should raise an error for a granted member key of a numeric level that is not a decimal number" do
      hexadecimal_key_expression = "CASE WHEN country = 'USA' THEN '0x41' ELSE country END"
      numeric_country_catalog = File.read(CATALOG_FILE).sub(
        %r{<Level name="Country" column="\w+" uniqueMembers="true"/>},
        %(<Level name="Country" type="Numeric" uniqueMembers="true"><KeyExpression><SQL>#{hexadecimal_key_expression}</SQL>) +
        %(</KeyExpression></Level>)
      )
      connect_with_sales_role(catalog_content: numeric_country_catalog) do
        hierarchy_grant hierarchy: '[Customers]', access: 'custom' do
          member_grant member: '[Customers].[0x41]', access: 'all'
        end
      end
      assert_raises(ArgumentError) { sales_result.drill_through(row: 0, column: 0) }
    end

    def gender_key_expression_catalog(key_expression)
      File.read(CATALOG_FILE).sub(
        %r{<Level name="Gender" column="\w+" uniqueMembers="true"/>},
        %(<Level name="Gender" uniqueMembers="true"><KeyExpression><SQL>#{key_expression}</SQL></KeyExpression></Level>)
      )
    end

    def gender_or_expression
      "gender = 'F' OR city = 'Altadena'"
    end

    it "should compare a key expression with an operator of a lower precedence than the comparison as one operand" do
      # Mondrian reads the members of a Boolean key expression without parentheses only from MySQL.
      skip "only MySQL loads the members of the key expression" unless MONDRIAN_DRIVER == 'mysql'
      granted_rows = lambda do |key_expression|
        connect_with_sales_role(catalog_content: gender_key_expression_catalog(key_expression)) do
          hierarchy_grant hierarchy: '[Gender]', access: 'custom' do
            member_grant member: '[Gender].[0]', access: 'all'
          end
        end
        sales_result.drill_through(row: 0, column: 0, return: ['[Measures].[Unit Sales]']).rows
      end
      parenthesized_rows = granted_rows.call("(#{gender_or_expression})")
      refute_empty parenthesized_rows
      assert_equal parenthesized_rows.size, granted_rows.call(gender_or_expression).size
    end

    it "should add the role conditions to a cell condition of a key expression with an operator of a lower precedence" do
      skip "only MySQL loads the members of the key expression" unless MONDRIAN_DRIVER == 'mysql'
      granted_rows = lambda do |key_expression|
        connect_with_sales_role(catalog_content: gender_key_expression_catalog(key_expression)) do
          hierarchy_grant hierarchy: '[Customers]', access: 'custom' do
            member_grant member: '[Customers].[Mexico]', access: 'all'
          end
        end
        @role_olap.from('Sales').columns('[Measures].[Unit Sales]').rows('[Gender].[1]').execute.
          drill_through(row: 0, column: 0, return: ['[Measures].[Unit Sales]']).rows
      end
      parenthesized_rows = granted_rows.call("(#{gender_or_expression})")
      refute_empty parenthesized_rows
      assert_equal parenthesized_rows.size, granted_rows.call(gender_or_expression).size
    end

    it "should apply the table filter of a dimension that only the role condition joins" do
      female_customers_catalog = File.read(CATALOG_FILE).
        sub(%r{<Table name="(customers)"/>}i, %q(<Table name="\1"><SQL>gender = 'F'</SQL></Table>))
      connect_with_sales_role(catalog_content: female_customers_catalog) do
        hierarchy_grant hierarchy: '[Customers]', access: 'custom', rollup_policy: 'partial' do
          member_grant member: '[Customers].[USA]', access: 'all'
        end
      end
      usa_result = @role_olap.from('Sales').columns('[Measures].[Unit Sales]').rows('[Customers].[USA]').execute
      usa_rows = usa_result.drill_through(row: 0, column: 0, return: ['[Measures].[Unit Sales]']).rows
      rows = sales_result.drill_through(row: 0, column: 0, return: ['[Measures].[Unit Sales]']).rows
      assert_equal usa_rows.size, rows.size
    end

    def quoted_identifier(name)
      dialect = @olap.raw_mondrian_connection.getSchema.getDialect
      dialect.quoteIdentifier(MONDRIAN_DRIVER == 'oracle' ? name.upcase : name)
    end

    def granted_drink_rows
      @olap.from('Sales').columns('[Measures].[Unit Sales]').rows('([Product].[Drink], [Customers].[USA].[CA])').execute.
        drill_through(row: 0, column: 0, return: ['[Measures].[Unit Sales]']).rows
    end

    # Returns the drill through rows of all customers with a role which grants the California customers.
    def drink_rows_with_key(drink_key)
      family_key_expression = "CASE WHEN product_family = 'Drink' THEN '#{drink_key}' ELSE product_family END"
      catalog_content = File.read(CATALOG_FILE).sub(
        %r{(<Level name="Product Family" table="\w+") column="\w+"\s+uniqueMembers="true"/>},
        %(\\1 uniqueMembers="true"><KeyExpression><SQL>#{family_key_expression}</SQL></KeyExpression></Level>)
      )
      connect_with_sales_role(catalog_content: catalog_content) do
        hierarchy_grant hierarchy: '[Customers]', access: 'custom', rollup_policy: 'partial' do
          member_grant member: '[Customers].[USA].[CA]', access: 'all'
        end
      end
      @role_olap.from('Sales').columns('[Measures].[Unit Sales]').rows("[Product].[#{drink_key}]").execute.
        drill_through(row: 0, column: 0, return: ['[Measures].[Unit Sales]']).rows
    end

    it "should not read the join conditions from a member key that contains a join condition" do
      join_condition = "#{quoted_identifier('sales')}.#{quoted_identifier('customer_id')} = " \
        "#{quoted_identifier('customers')}.#{quoted_identifier('id')}"
      refute_empty granted_drink_rows
      assert_equal granted_drink_rows.size, drink_rows_with_key("x and #{join_condition} or 1 = 1 and y").size
    end

    it "should not read the SQL clauses from a member key that contains SQL keywords" do
      assert_equal granted_drink_rows.size, drink_rows_with_key("x from #{quoted_identifier('sales')} where 1 = 1 -- ").size
    end

    it "should find the SQL clauses outside a string literal with a quote escaped by a backslash" do
      # The BigQuery dialect escapes a backslash and a quote in a string literal with a backslash.
      backslash_escaping_dialect = Object.new
      def backslash_escaping_dialect.quoteStringLiteral(buffer, value)
        buffer.append("'#{value.gsub('\\') { '\\\\' }.gsub("'") { "\\'" }}'")
      end
      key_literal = "'x\\' from t where 1 = 1 or k = \\''"
      sql = "select a from s where s.k = #{key_literal} order by a"
      clauses = Mondrian::OLAP::Result::DrillThrough.sql_clauses_match(sql,
        /\Aselect (.*) from (.*) where (.*) order by (.*)\Z/m, backslash_escaping_dialect)
      assert_equal ['a', 's', "s.k = #{key_literal}", 'a'], clauses
    end
  end

  describe "drill through cell with several roles" do
    before(:all) do
      customers_role = lambda do |name, member, hierarchy_options = {}|
        Mondrian::OLAP::Schema::Role.new(name) do
          schema_grant access: 'none' do
            cube_grant cube: 'Sales', access: 'all' do
              if member
                hierarchy_grant hierarchy_options.merge(hierarchy: '[Customers]', access: 'custom') do
                  member_grant member: member, access: 'all'
                end
              end
            end
          end
        end
      end
      roles = [
        customers_role.call('USA states', '[Customers].[USA]', bottom_level: '[Customers].[State Province]'),
        customers_role.call('Canada', '[Customers].[Canada]'),
        customers_role.call('Mexico', '[Customers].[Mexico]'),
        customers_role.call('All customers', nil),
        customers_role.call('California', '[Customers].[USA].[CA]', top_level: '[Customers].[State Province]'),
        customers_role.call('Burnaby', '[Customers].[Canada].[BC].[Burnaby]', top_level: '[Customers].[City]')
      ]
      roles_xml = roles.map { |role| Nokogiri::XML(role.to_xml).root.to_xml }.join("\n")
      catalog_content = File.read(CATALOG_FILE).sub('</Schema>', "#{roles_xml}\n</Schema>")
      @roles_olap = Mondrian::OLAP::Connection.create(CONNECTION_PARAMS.merge(catalog_content: catalog_content))
    end

    after(:all) do
      @roles_olap&.close
    end

    def drill_through(role_names, params = {})
      @roles_olap.role_names = role_names
      result = @roles_olap.from('Sales').columns('[Measures].[Unit Sales]').rows('[Customers].[All Customers]').execute
      result.drill_through(params.merge(row: 0, column: 0))
    end

    def customer_rows_count(countries)
      @sql.select_value(<<~SQL).to_i
        SELECT COUNT(*) FROM sales, customers
        WHERE sales.customer_id = customers.id AND customers.country IN (#{countries.map { |c| "'#{c}'" }.join(', ')})
      SQL
    end

    it "should return a level below the bottom level of the role that grants a member without values" do
      ['USA states', 'Canada'].permutation.each do |role_names|
        rows = drill_through(role_names, return: ['[Customers].[Country]', '[Customers].[City]']).rows
        assert_equal customer_rows_count(%w(USA Canada)), rows.size
        assert_equal [nil], rows.map(&:last).uniq
      end
    end

    it "should return only the levels down to the bottom level of the role that grants a member without return fields" do
      drill_through = drill_through(['USA states', 'Canada'])
      labels = drill_through.column_labels
      assert_includes labels, 'State Province'
      assert_empty labels & ['City', 'Name']
      assert_equal customer_rows_count(%w(USA Canada)), drill_through.rows.size
    end

    it "should return a level that each role reaches with its bottom level" do
      rows = drill_through(['Canada', 'Mexico'], return: ['[Customers].[Country]', '[Customers].[City]']).rows
      assert_equal customer_rows_count(%w(Canada Mexico)), rows.size
      assert_equal %w(Canada Mexico), rows.map(&:first).uniq.sort
    end

    it "should return every level when a role grants the whole hierarchy" do
      rows = drill_through(['USA states', 'All customers'], return: ['[Customers].[Country]', '[Customers].[City]']).rows
      assert_equal customer_rows_count(%w(USA Canada Mexico)), rows.size
    end

    it "should return the rows of a member that a role grants below the top level of another role" do
      @roles_olap.role_names = ['California', 'Burnaby']
      result = @roles_olap.from('Sales').columns('[Measures].[Unit Sales]').
        rows('[Customers].[Canada].[BC].[Burnaby]').execute
      rows = result.drill_through(row: 0, column: 0, return: ['[Customers].[City]']).rows
      assert_equal @sql.select_value(<<~SQL).to_i, rows.size
        SELECT COUNT(*) FROM sales, customers
        WHERE sales.customer_id = customers.id AND customers.city = 'Burnaby'
      SQL
      assert_equal ['Burnaby'], rows.flatten.uniq
    end

    def burnaby_result_with_california_and_burnaby_roles
      @roles_olap.role_names = ['California', 'Burnaby']
      @roles_olap.from('Sales').columns('[Measures].[Unit Sales]').rows('[Customers].[Canada].[BC].[Burnaby]').execute
    end

    it "should return the state of a member that a role grants below the top level without values" do
      assert_nil @roles_olap.tap { |olap| olap.role_names = ['California', 'Burnaby'] }.
        cube('Sales').member('[Customers].[Canada].[BC]')
      rows = burnaby_result_with_california_and_burnaby_roles.drill_through(row: 0, column: 0,
        return: ['[Customers].[State Province]', '[Customers].[City]']).rows
      refute_empty rows
      assert_equal [[nil, 'Burnaby']], rows.uniq
    end

    it "should not return the state of a member that a role grants below the top level without return fields" do
      labels = burnaby_result_with_california_and_burnaby_roles.drill_through(row: 0, column: 0, max_rows: 1).column_labels
      assert_includes labels, 'City'
      refute_includes labels, 'State Province'
    end
  end

  describe "drill through cell with a role on parent child and nullable hierarchies" do
    before(:all) do
      @schema = Mondrian::OLAP::Schema.define do
        cube 'Sales' do
          table 'sales'
          # Each customer after the first ten reports to the customer with an ID smaller by ten.
          # The customer with a large ID is excluded, because its ID overflows the Oracle integer key.
          dimension 'Employees', foreign_key: 'customer_id' do
            hierarchy has_all: true, primary_key: 'id' do
              table 'customers' do
                sql 'customers.id < 1000'
              end
              level 'Employee', column: 'id', name_column: 'fullname', unique_members: true, type: 'Numeric' do
                parent_expression do
                  sql 'CASE WHEN customers.id > 10 THEN customers.id - 10 END'
                end
              end
            end
          end
          # Customers from Mexico have a NULL country key.
          dimension 'Country', foreign_key: 'customer_id' do
            hierarchy has_all: true, primary_key: 'id' do
              table 'customers', alias: 'countries'
              level 'Country', unique_members: true do
                key_expression do
                  sql "CASE WHEN countries.country <> 'Mexico' THEN countries.country END"
                end
              end
            end
          end
          measure 'Unit Sales', column: 'unit_sales', aggregator: 'sum'
        end
        role 'First11 manager' do
          schema_grant access: 'all' do
            cube_grant cube: 'Sales', access: 'all' do
              hierarchy_grant hierarchy: '[Employees]', access: 'custom' do
                member_grant member: '[Employees].[First1 Last1].[First11 Last11]', access: 'all'
              end
            end
          end
        end
        role 'Mexico manager' do
          schema_grant access: 'all' do
            cube_grant cube: 'Sales', access: 'all' do
              # The full rollup policy would return the fact rows without a customer.
              hierarchy_grant hierarchy: '[Country]', access: 'custom', rollup_policy: 'partial' do
                member_grant member: '[Country].[#null]', access: 'all'
              end
            end
          end
        end
      end
      # Customer 11 and its descendants have one sales row each, customer 1 is visible only as their supervisor.
      @first11_subtree_ids = (11..91).step(10).to_a
    end

    after(:each) do
      @olap&.close
    end

    def employee_ids(olap)
      result = olap.from('Sales').columns('[Measures].[Unit Sales]').execute
      result.drill_through(row: 0, column: 0, return: ['[Employees].[Employee]', '[Measures].[Unit Sales]']).
        rows.map { |row| row.first.to_i }
    end

    it "should return the rows of the granted parent child subtree" do
      @olap = Mondrian::OLAP::Connection.create(CONNECTION_PARAMS.merge(schema: @schema))
      @olap.role_name = 'First11 manager'
      assert_equal @first11_subtree_ids, employee_ids(@olap).sort
    end

    it "should apply the role from the connection string" do
      @olap = Mondrian::OLAP::Connection.create(CONNECTION_PARAMS.merge(schema: @schema, role: 'First11 manager'))
      assert_nil @olap.role_name
      assert_equal @first11_subtree_ids, employee_ids(@olap).sort
    end

    it "should return the rows of a granted member with a NULL key" do
      @olap = Mondrian::OLAP::Connection.create(CONNECTION_PARAMS.merge(schema: @schema))
      @olap.role_name = 'Mexico manager'
      mexico_ids = @sql.select_values(<<~SQL).map(&:to_i)
        SELECT customers.id FROM sales, customers WHERE sales.customer_id = customers.id AND customers.country = 'Mexico'
      SQL
      refute_empty mexico_ids
      assert_equal mexico_ids.sort, employee_ids(@olap).sort
    end

    it "should not return a row without a dimension row for a granted member with a NULL key" do
      @olap = Mondrian::OLAP::Connection.create(CONNECTION_PARAMS.merge(schema: @schema))
      skip "ClickHouse stores a NULL foreign key as 0 in the non-Nullable test columns" if MONDRIAN_DRIVER == 'clickhouse'
      @olap.role_name = 'Mexico manager'
      mexico_rows_count = @sql.select_value(<<~SQL).to_i
        SELECT COUNT(*) FROM sales, customers WHERE sales.customer_id = customers.id AND customers.country = 'Mexico'
      SQL
      @sql.execute("INSERT INTO sales (product_id, time_id, customer_id, unit_sales) VALUES (1, 1, NULL, 1)")
      result = @olap.from('Sales').columns('[Measures].[Unit Sales]').execute
      rows = result.drill_through(row: 0, column: 0, return: ['[Measures].[Unit Sales]']).rows
      assert_equal mexico_rows_count, rows.size
    ensure
      @sql.execute("DELETE FROM sales WHERE customer_id IS NULL")
    end
  end

  describe "drill through virtual cube cell with a role on a dimension table alias" do
    before(:all) do
      schema = Mondrian::OLAP::Schema.define do
        dimension 'Customers' do
          hierarchy has_all: true, primary_key: 'id' do
            table 'customers'
            level 'Country', column: 'country', unique_members: true
          end
        end
        # Mondrian joins the customers table of the second dimension usage with another table alias.
        # The test promotion IDs match the IDs of customers from Canada only.
        cube 'Sales' do
          table 'sales'
          dimension_usage 'Customers', source: 'Customers', foreign_key: 'customer_id'
          dimension_usage 'Promotion Customers', source: 'Customers', foreign_key: 'promotion_id'
          measure 'Unit Sales', column: 'unit_sales', aggregator: 'sum'
        end
        cube 'Sales Costs' do
          table 'sales'
          dimension_usage 'Customers', source: 'Customers', foreign_key: 'customer_id'
          measure 'Store Cost', column: 'store_cost', aggregator: 'sum'
        end
        virtual_cube 'Sales Virtual' do
          virtual_cube_dimension 'Customers', cube_name: 'Sales'
          virtual_cube_dimension 'Promotion Customers', cube_name: 'Sales'
          virtual_cube_measure '[Measures].[Unit Sales]', cube_name: 'Sales'
          virtual_cube_measure '[Measures].[Store Cost]', cube_name: 'Sales Costs'
        end
        role 'No customers' do
          schema_grant access: 'none' do
            cube_grant cube: 'Sales Virtual', access: 'all' do
              dimension_grant dimension: '[Customers]', access: 'none'
              dimension_grant dimension: '[Promotion Customers]', access: 'none'
            end
          end
        end
        role 'Promotion customers' do
          schema_grant access: 'none' do
            cube_grant cube: 'Sales Virtual', access: 'all' do
              dimension_grant dimension: '[Customers]', access: 'none'
            end
          end
        end
        role 'Canada promotion customers' do
          schema_grant access: 'none' do
            cube_grant cube: 'Sales Virtual', access: 'all' do
              hierarchy_grant hierarchy: '[Promotion Customers]', access: 'custom' do
                member_grant member: '[Promotion Customers].[Canada]', access: 'all'
              end
            end
          end
        end
      end
      @olap = Mondrian::OLAP::Connection.create(CONNECTION_PARAMS.merge(schema: schema))
      @olap.role_name = 'Canada promotion customers'
      @customer_countries = @sql.select_values(<<~SQL)
        SELECT customers.country FROM sales, customers, customers promotion_customers
        WHERE sales.customer_id = customers.id AND sales.promotion_id = promotion_customers.id AND
          promotion_customers.country = 'Canada'
      SQL
    end

    after(:all) do
      @olap&.close
    end

    def drill_through_rows(return_fields)
      result = @olap.from('Sales Virtual').columns('[Measures].[Unit Sales]').execute
      result.drill_through(row: 0, column: 0, return: return_fields).rows
    end

    it "should limit the rows by the table alias of the drill through cube" do
      refute_empty @customer_countries
      assert_equal @customer_countries.size, drill_through_rows(['[Measures].[Unit Sales]']).size
    end

    it "should limit the rows by the restricted hierarchy when another hierarchy of its table is returned" do
      refute_equal ['Canada'], @customer_countries.uniq
      rows = drill_through_rows(['[Customers].[Country]', '[Measures].[Unit Sales]'])
      assert_equal @customer_countries.sort, rows.map(&:first).sort
    end

    it "should return the values of the return fields from the table aliases of the drill through cube" do
      @olap.role_name = nil
      # Explicit return fields keep their names, and ClickHouse rejects the same alias of two columns.
      rows = drill_through_rows(['[Promotion Customers].[Country]', '[Measures].[Unit Sales]'])
      assert_equal @customer_countries.size, rows.size
      assert_equal ['Canada'], rows.map(&:first).uniq
    ensure
      @olap.role_name = 'Canada promotion customers'
    end

    it "should return the values of the default fields from the table aliases of the drill through cube" do
      result = @olap.from('Sales Virtual').columns('[Measures].[Unit Sales]').execute
      drill_through = result.drill_through(row: 0, column: 0)
      labels = drill_through.column_labels
      rows = drill_through.rows
      assert_equal @customer_countries.sort, rows.map { |row| row[labels.index('Country')] }.sort
      assert_equal ['Canada'], rows.map { |row| row[labels.index('Country_0')] }.uniq
    end

    it "should return a measure of another cube with the same fact table without values like Mondrian" do
      return_fields = ['[Measures].[Unit Sales]', '[Measures].[Store Cost]']
      store_costs = lambda do
        @olap.from('Sales Virtual').columns('[Measures].[Unit Sales]').execute_drill_through(return: return_fields).
          rows.map(&:last).uniq
      end
      @olap.role_name = nil
      assert_equal [nil], store_costs.call
      @olap.role_name = 'Canada promotion customers'
      assert_equal [nil], store_costs.call
    ensure
      @olap.role_name = 'Canada promotion customers'
    end

    it "should return a level of another cube without values when the role denies a level of the same table" do
      skip "ClickHouse rejects the same alias of the two Country fields" if MONDRIAN_DRIVER == 'clickhouse'
      @olap.role_name = 'Promotion customers'
      result = @olap.from('Sales Virtual').columns('[Measures].[Store Cost]').execute
      rows = result.drill_through(row: 0, column: 0,
        return: ['[Customers].[Country]', '[Promotion Customers].[Country]', '[Measures].[Store Cost]']).rows
      refute_empty rows
      # Oracle returns the empty string of a field without values as NULL.
      assert_equal [[nil, '']], rows.map { |row| [row[0], row[1].to_s] }.uniq
    ensure
      @olap.role_name = 'Canada promotion customers'
    end

    it "should return the default measure when the role denies every dimension" do
      @olap.role_name = 'No customers'
      result = @olap.from('Sales Virtual').columns('[Measures].[Unit Sales]').execute
      drill_through = result.drill_through(row: 0, column: 0)
      assert_equal ['Unit Sales'], drill_through.column_labels
      assert_equal @sql.select_value('SELECT COUNT(*) FROM sales').to_i, drill_through.rows.size
    ensure
      @olap.role_name = 'Canada promotion customers'
    end

    it "should make the default field aliases unique like Mondrian" do
      default_labels = lambda do
        result = @olap.from('Sales Virtual').columns('[Measures].[Unit Sales]').execute
        result.drill_through(row: 0, column: 0, max_rows: 1).column_labels
      end
      @olap.role_name = nil
      unrestricted_labels = default_labels.call
      @olap.role_name = 'Canada promotion customers'
      assert_equal unrestricted_labels, default_labels.call
    ensure
      @olap.role_name = 'Canada promotion customers'
    end
  end

  describe "drill through virtual cube cell with return" do
    before(:all) do
      @query = @olap.from('Sales and Warehouse')
      @result = @query.columns(
          '[Measures].[Unit Sales]', '[Measures].[Store Sales]',
          '[Measures].[Units Shipped]', '[Measures].[Products with units shipped]'
        ).
        rows('[Product].children').
        where('[Time].[2010].[Q1]', '[Time].[2010].[Q2]').
        execute
    end

    it "should be virtual cube" do
      assert @olap.cube('Sales and Warehouse').virtual?
    end

    it "should return specified fields from other cubes as empty strings" do
      @drill_through = @result.drill_through(row: 0, column: 3, return: [
        '[Time].[Month]',
        '[Product].[Product Family]',
        '[Customers].[City]', # missing in Warehouse cube
        '[Measures].[Unit Sales]', # missing in Warehouse cube
        '[Measures].[Units Shipped]',
        '[Measures].[Products with units shipped]'
      ])
      assert_equal [
        "Month (Key)",
        "Product Family (Key)",
        "City (Key)",
        "Unit Sales",
        "Units Shipped",
        "Products with units shipped"
      ], @drill_through.column_labels
      # Validate that only City and Unit Sales values are missing
      assert_equal [
        [true, true, false, false, true, true]
      ], @drill_through.rows.map { |r| r.map(&:present?) }.uniq
    end
  end

  describe "drill through statement" do
    before(:all) do
      @query = @olap.from('Sales').
        columns('[Measures].[Unit Sales]', '[Measures].[Store Sales]').
        rows('[Product].children').
        where('[Time].[2010].[Q1]', '[Customers].[USA].[CA]')
    end

    it "should return column labels" do
      @drill_through = @query.execute_drill_through
      assert_equal [
        "Year", "Quarter", "Month", "Week", "Day",
        "Product Family", "Product Department", "Product Category", "Product Subcategory", "Brand Name", "Product Name",
        "State Province", "City", "Name", "Name (Key)",
        "Gender",
        "Unit Sales"
      ], @drill_through.column_labels
    end

    it "should return row values" do
      @drill_through = @query.execute_drill_through
      assert_equal 15, @drill_through.rows.size # number of generated test rows
    end

    it "should return only specified max rows" do
      drill_through = @query.execute_drill_through(max_rows: 10)
      assert_equal 10, drill_through.rows.size
    end

    it "should return only specified fields" do
      @drill_through = @query.execute_drill_through(return: [
        '[Time].[Month]',
        '[Product].[Product Family]',
        '[Customers].[City]',
        '[Measures].[Unit Sales]', '[Measures].[Store Sales]'
      ])
      assert_equal [
        "Month",
        "Product Family",
        "City",
        "Unit Sales", "Store Sales"
      ], @drill_through.column_labels
    end

  end

  describe "parse expression" do
    it "should parse expression" do
      assert_kind_of Java::MondrianOlap::Literal, @olap.parse_expression("1")
    end

    it "should raise error when invalid expression" do
      expression = "1, dummy"
      error = assert_raises(Mondrian::OLAP::Error) {
        @olap.parse_expression expression
      }
      assert_kind_of Mondrian::OLAP::Error, error
      assert_equal "mondrian.olap.MondrianException: Mondrian Error:Failed to parse query '#{expression}'", error.message
      assert_equal "Syntax error at line 1, column 2, token ','", error.root_cause_message
    end
  end

  describe "schema cache" do
    before(:all) do
      product_id = @sql.select_value("SELECT MIN(id) FROM products")
      time_id = @sql.select_value("SELECT MIN(id) FROM #{qt :time}")
      customer_id = @sql.select_value("SELECT MIN(id) FROM customers")
      @condition = "product_id = #{product_id} AND time_id = #{time_id} AND customer_id = #{customer_id}"
      # check expected initial value
      @first_unit_sales = 1
      assert_equal @first_unit_sales, @sql.select_value("SELECT unit_sales FROM sales WHERE #{@condition}").to_i
    end

    before do
      create_olap_connection
      @unit_sales = query_unit_sales_value

      update_first_unit_sales(@first_unit_sales + 1)

      # should still use previous value from cache
      create_olap_connection
      assert_equal @unit_sales, query_unit_sales_value
    end

    after do
      update_first_unit_sales(@first_unit_sales)
      Mondrian::OLAP::Connection.flush_schema_cache
    end

    def create_olap_connection(options = {})
      @olap2.close if @olap2
      @olap2 = Mondrian::OLAP::Connection.create(CONNECTION_PARAMS_WITH_CATALOG.merge(options))
    end

    def update_first_unit_sales(value)
      @sql.update "UPDATE sales SET unit_sales = #{value} WHERE #{@condition}"
    end

    def query_unit_sales_value
      @olap2.from('Sales').columns('[Measures].[Unit Sales]').execute.values.first
    end

    it "should flush schema cache" do
      @olap2.flush_schema
      create_olap_connection
      assert_equal @unit_sales + 1, query_unit_sales_value
    end

    it "should remove schema by key" do
      Mondrian::OLAP::Connection.flush_schema(@olap2.schema_key)
      create_olap_connection
      assert_equal @unit_sales + 1, query_unit_sales_value
    end

  end

  describe "profiling" do
    before(:all) do
      if @olap
        @olap.flush_schema
        @olap.close
      end
      @olap = Mondrian::OLAP::Connection.create(CONNECTION_PARAMS_WITH_CATALOG)
      @result = @olap.execute "SELECT [Measures].[Unit Sales] ON COLUMNS, [Product].Children ON ROWS FROM [Sales]",
        profiling: true
      @result.profiling_mark_full("MDX query time", 100)
    end

    it "should return query plan" do
      # Normalize anonymous inner class indices in BuiltinFunTable — javac numbering
      # shifts across JDK builds (different vendors emit/skip dead-code anonymous
      # classes differently), and we don't want to rewrite this test on every rebuild.
      plan = @result.profiling_plan.gsub(/BuiltinFunTable\$\d+\$\d+/, "BuiltinFunTable$N$N")
      assert_like <<~EOS, plan
        Axis (COLUMNS):
        SetListCalc(name=SetListCalc, class=class mondrian.olap.fun.SetFunDef$SetListCalc,
                    type=SetType<MemberType<member=[Measures].[Unit Sales]>>, resultStyle=MUTABLE_LIST)
            2(name=2, class=class mondrian.olap.fun.SetFunDef$SetListCalc$2,
                    type=MemberType<member=[Measures].[Unit Sales]>, resultStyle=VALUE)
                Literal(name=Literal, class=class mondrian.calc.impl.ConstantCalc,
                    type=MemberType<member=[Measures].[Unit Sales]>, resultStyle=VALUE_NOT_NULL, value=[Measures].[Unit Sales])

        Axis (ROWS):
        Children(name=Children, class=class mondrian.olap.fun.BuiltinFunTable$N$N,
                    type=SetType<MemberType<hierarchy=[Product]>>, resultStyle=LIST)
            CurrentMemberFixed(hierarchy=[Product], name=CurrentMemberFixed,
                    class=class mondrian.olap.fun.HierarchyCurrentMemberFunDef$FixedCalcImpl,
                    type=MemberType<hierarchy=[Product]>, resultStyle=VALUE)
      EOS
    end

    it "should return SQL timing string" do
      assert_match %r{^SqlStatement-Segment.load invoked 1 times for total of \d+ms.  \(Avg. \d+ms/invocation\)$},
        @result.profiling_timing_string.strip
    end

    it "should return custom profiling string" do
      assert_match %r{^MDX query time invoked 1 times for total of 100ms.  \(Avg. 100ms/invocation\)$},
        @result.profiling_timing_string.strip
    end

    it "should return total duration" do
      assert_operator @result.total_duration, :>, 0
    end
  end

  describe "error with profiling" do
    before(:all) do
      @olap = Mondrian::OLAP::Connection.create(CONNECTION_PARAMS_WITH_CATALOG)
      begin
        @olap.execute <<-MDX, profiling: true
          SELECT [Measures].[Unit Sales] ON COLUMNS,
          FILTER([Customers].Children, ([Customers].DefaultMember, [Measures].[Unit Sales]) > 'dummy') ON ROWS
          FROM [Sales]
        MDX
      rescue => e
        @error = e
      end
    end

    it "should return query plan" do
      assert_match /^Axis \(COLUMNS\):/, @error.profiling_plan
    end

    it "should return timing string" do
      assert_match %r{^FilterFunDef invoked 1 times for total of \d+ms.  \(Avg. \d+ms/invocation\)$},
        @error.profiling_timing_string
    end
  end

  describe "timeout" do
    before(:all) do
      @schema = Mondrian::OLAP::Schema.new
      @schema.define do
        cube 'Sales' do
          table 'sales'
          dimension 'Customers', foreign_key: 'customer_id' do
            hierarchy all_member_name: 'All Customers', primary_key: 'id' do
              table 'customers'
              level 'Name', column: 'fullname'
            end
          end
          calculated_member 'Sleep 5' do
            dimension 'Measures'
            formula 'Sleep(5)'
          end
          calculated_member 'Sleep 0' do
            dimension 'Measures'
            formula 'Sleep(0)'
          end
        end
        user_defined_function 'Sleep' do
          ruby do
            parameters :numeric
            returns :numeric
            def call(n)
              sleep n
              n
            end
          end
        end
      end
      @olap = Mondrian::OLAP::Connection.create(CONNECTION_PARAMS.merge schema: @schema)
    end

    it "should raise timeout error for long queries" do
      error = assert_raises(Mondrian::OLAP::Error) do
        @olap.from('Sales').columns('[Measures].[Sleep 5]').execute(timeout: 0.1)
      end
      assert_kind_of Mondrian::OLAP::Error, error
      assert_equal 'org.olap4j.OlapException: Mondrian Error:Query timeout of 0 seconds reached', error.message
    end

    it "should not raise timeout error for short queries" do
      assert_equal [0], @olap.from('Sales').columns('[Measures].[Sleep 0]').execute(timeout: 1).values
    end
  end

end
